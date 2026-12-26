import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import { TextGenerationError } from "@t3tools/contracts/git";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { isProviderAvailable, isProviderTextGenerationCapable } from "@t3tools/contracts/server";
import {
  resolveProjectProviderInstanceEnabled,
  type ServerSettings as ServerSettingsData,
} from "@t3tools/contracts/settings";
import * as DateTime from "effect/DateTime";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import { textGenerationFallbackCandidates } from "@t3tools/shared/serverSettings";
import * as ServerSettings from "../serverSettings.ts";
import type { ProviderTextGeneration } from "@t3tools/provider-core/server/textGeneration";

import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import { ThreadUsageCheck } from "../usage/ThreadUsageCheck.fork.ts";
import {
  CODEX_PAUSED_DETAIL,
  CODEX_QUOTA_DETAIL,
  CODEX_TEXT_ADMISSION_TIMEOUT,
  codexFundingPolicy,
} from "../usage/codexUsageAdmission.fork.ts";
import * as ThreadTitleLinks from "./ThreadTitleLinks.ts";
import * as TextGenerators from "./TextGenerators.ts";
import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";

export type {
  BranchNameGenerationInput,
  BranchNameGenerationResult,
  CommitMessageGenerationInput,
  CommitMessageGenerationResult,
  PrContentGenerationInput,
  PrContentGenerationResult,
  ReviewGuideGenerationInput,
  ReviewGuideGenerationResult,
  ThreadTitleGenerationInput,
  ThreadTitleGenerationResult,
  TranscriptionPostProcessingInput,
  TranscriptionPostProcessingResult,
} from "@t3tools/provider-core/server/textGeneration";

export class TextGeneration extends Context.Service<TextGeneration, ProviderTextGeneration>()(
  "t3/textGeneration/TextGeneration",
) {}

type TextGenerationOp =
  | "generateCommitMessage"
  | "generatePrContent"
  | "generateBranchName"
  | "generateThreadTitle"
  | "generateReviewGuide"
  | "generateTranscriptionPostProcessing";

const resolveInstance = (
  registry: ProviderInstanceRegistry.ProviderInstanceRegistry["Service"],
  operation: TextGenerationOp,
  instanceId: ProviderInstanceId,
): Effect.Effect<ProviderInstance["textGeneration"], TextGenerationError> =>
  registry.getInstance(instanceId).pipe(
    Effect.flatMap((instance) =>
      instance
        ? Effect.succeed(instance.textGeneration)
        : Effect.fail(
            new TextGenerationError({
              operation,
              detail: `No provider instance registered for id '${instanceId}'.`,
            }),
          ),
    ),
  );

/** @public */
export const make = Effect.gen(function* () {
  const registry = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const sourceControl = yield* SourceControlProviderRegistry.SourceControlProviderRegistry;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const usage = yield* ThreadUsageCheck;
  const installationGate = yield* ProviderInstallationGate.ProviderInstallationGate;
  const textGenerators = yield* TextGenerators.TextGenerators;
  const generate = Effect.fn("TextGeneration.generate")(function* <A>(
    operation: TextGenerationOp,
    selection: ModelSelection,
    projectId: ProjectId | null | undefined,
    cwd: string,
    invoke: (
      service: ProviderTextGeneration,
      modelSelection: ModelSelection,
    ) => Effect.Effect<A, TextGenerationError>,
  ) {
    const textGenerator = yield* textGenerators.runner(selection.instanceId);
    const rejectedId = selection.instanceId;
    if (textGenerator !== undefined && operation !== "generateReviewGuide") {
      return yield* invoke(
        TextGenerationOperations.fromRunner("TextGenerator", textGenerator),
        selection,
      );
    }
    const instances = yield* registry.listInstances;
    const snapshots = yield* Effect.forEach(instances, (instance) => instance.snapshot.getSnapshot);
    const investigates = (instanceId: string) =>
      instances.some(
        (instance) => instance.instanceId === instanceId && instance.investigatesCheckout === true,
      );
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const selected = snapshots.find((provider) => provider.instanceId === selection.instanceId);
    const selectedDisabled = selected?.enabled === false;
    // A review guide reaches a text generator or non-investigating agent only through a fallback.
    const cannotInvestigate =
      operation === "generateReviewGuide" &&
      (textGenerator !== undefined ||
        (selected !== undefined && !investigates(selected.instanceId)));
    // Only a failed probe counts: a pending one is also not installed yet.
    const unusable =
      cannotInvestigate ||
      selectedDisabled ||
      (selected?.enabled === true &&
        (!isProviderTextGenerationCapable(selected) ||
          selected.models.find((model) => model.slug === selection.model)
            ?.supportsTextGeneration === false ||
          (selected.status === "error" &&
            (!selected.installed || selected.auth.status === "unauthenticated"))));
    const readSettings = (detail: string) =>
      serverSettings.getSettings.pipe(
        Effect.mapError((cause) => new TextGenerationError({ operation, detail, cause })),
      );
    const codexSettings = readSettings("Could not read Codex quota settings.");
    const checkCodexUsage = (
      candidate: ModelSelection,
      preferences: ServerSettingsData,
      refresh = true,
    ) =>
      usage
        .check({
          modelSelection: candidate,
          ...codexFundingPolicy(preferences, { funding: "inherit" }),
          cwd,
          refresh,
        })
        .pipe(
          // Choosing a text model must not wait out a session's launch bound; unknown admits.
          Effect.timeoutOption(CODEX_TEXT_ADMISSION_TIMEOUT),
          Effect.map((reading) =>
            reading._tag === "Some" ? reading.value : ({ status: "unknown" } as const),
          ),
          Effect.map((reading) => ({
            refused: reading.status === "limited",
            // Nothing judges a direct login's quota, so its last reading picks the model.
            limited:
              reading.status === "limited" ||
              (reading.nativeRoute === true &&
                exhaustedUsageWindow(
                  snapshots.find((provider) => provider.instanceId === candidate.instanceId),
                  now,
                  candidate.model,
                ) !== undefined),
          })),
        );
    const selectedSettings =
      !unusable && selected?.driver === "codex" ? yield* codexSettings : undefined;
    const codexUsage =
      selectedSettings !== undefined && !selectedSettings.codexPaused
        ? yield* checkCodexUsage(selection, selectedSettings)
        : undefined;
    const limited =
      selectedSettings !== undefined
        ? codexUsage?.limited === true
        : !unusable && exhaustedUsageWindow(selected, now, selection.model) !== undefined;
    if (unusable || limited) {
      const settings =
        selectedSettings ?? (yield* readSettings("Could not read fallback model settings."));
      const rejected = selection;
      const fallbackWhere = Effect.fnUntraced(function* (sameInstance: boolean) {
        const candidates = textGenerationFallbackCandidates(settings.providerInstances, {
          defaultModelSelection: settings.defaultModelSelection,
        });
        for (const { selection: candidate } of candidates) {
          const { instanceId, model } = candidate;
          const provider = snapshots.find((snapshot) => snapshot.instanceId === instanceId);
          const isRejectedInstance = instanceId === rejected.instanceId;
          if (
            isRejectedInstance !== sameInstance ||
            (isRejectedInstance && model === rejected.model) ||
            provider?.enabled !== true ||
            !resolveProjectProviderInstanceEnabled(settings, projectId ?? null, instanceId) ||
            !provider.installed ||
            provider.auth.status === "unauthenticated" ||
            provider.status === "error" ||
            !isProviderAvailable(provider) ||
            !isProviderTextGenerationCapable(provider) ||
            provider.models.find((entry) => entry.slug === model)?.supportsTextGeneration ===
              false ||
            (operation === "generateReviewGuide" && !investigates(instanceId))
          ) {
            continue;
          }

          if (provider.driver === "codex") {
            if (settings.codexPaused || (yield* checkCodexUsage(candidate, settings)).limited)
              continue;
          } else if (exhaustedUsageWindow(provider, now, model)) {
            continue;
          }
          return candidate;
        }
        return undefined;
      });
      // Another instance first; the rejected instance's other models only when none qualifies.
      selection = (yield* fallbackWhere(false)) ?? (yield* fallbackWhere(true)) ?? selection;
      // Limited Codex with no fallback: this reading already decided, so don't read it again.
      if (codexUsage?.refused === true && selection === rejected) {
        return yield* new TextGenerationError({ operation, detail: CODEX_QUOTA_DETAIL });
      }
    }
    if (cannotInvestigate && selection.instanceId === rejectedId) {
      return yield* new TextGenerationError({
        operation,
        detail:
          "Review guides need a coding agent that can read the checkout. None is ready. Pick Codex or Claude as the review guide model in Settings → Source control & issues.",
      });
    }
    if (selectedDisabled && selection.instanceId === selected.instanceId) {
      return yield* new TextGenerationError({
        operation,
        detail:
          "No text generation provider is available. Enable a provider that can generate text in Settings → Providers.",
      });
    }
    return yield* installationGate.execute(
      selection.instanceId,
      resolveInstance(registry, operation, selection.instanceId).pipe(
        Effect.flatMap((service) =>
          Effect.gen(function* () {
            if (
              snapshots.find((provider) => provider.instanceId === selection.instanceId)?.driver ===
              "codex"
            ) {
              // Codex text generation admits itself on the config its command uses.
              if ((yield* codexSettings).codexPaused) {
                return yield* new TextGenerationError({ operation, detail: CODEX_PAUSED_DETAIL });
              }
            }
            return yield* invoke(service, selection);
          }),
        ),
      ),
    );
  });
  return TextGeneration.of({
    generateCommitMessage: Effect.fn("TextGeneration.generateCommitMessage")(function (input) {
      return generate(
        "generateCommitMessage",
        input.modelSelection,
        input.projectId,
        input.cwd,
        (service, modelSelection) => service.generateCommitMessage({ ...input, modelSelection }),
      );
    }),
    generatePrContent: Effect.fn("TextGeneration.generatePrContent")(function (input) {
      return generate(
        "generatePrContent",
        input.modelSelection,
        input.projectId,
        input.cwd,
        (service, modelSelection) => service.generatePrContent({ ...input, modelSelection }),
      );
    }),
    generateBranchName: Effect.fn("TextGeneration.generateBranchName")(function* (input) {
      // The provider starts its own limit only once the installation gate lets the call in, so the
      // wait for a provider update needs one too.
      const admitted = yield* Deferred.make<void>();
      const admissionTimeout = Deferred.await(admitted).pipe(
        TextGenerationOperations.timeoutResponse({
          operation: "generateBranchName",
          responseTimeout: input.responseTimeout,
        }),
        Effect.andThen(Effect.never),
      );
      return yield* generate(
        "generateBranchName",
        input.modelSelection,
        input.projectId,
        input.cwd,
        (service, modelSelection) =>
          Deferred.succeed(admitted, undefined).pipe(
            Effect.andThen(service.generateBranchName({ ...input, modelSelection })),
          ),
      ).pipe(Effect.raceFirst(admissionTimeout));
    }),
    generateReviewGuide: Effect.fn("TextGeneration.generateReviewGuide")(function (input) {
      return generate(
        "generateReviewGuide",
        input.modelSelection,
        input.projectId,
        input.cwd,
        (service, modelSelection) => service.generateReviewGuide({ ...input, modelSelection }),
      );
    }),
    generateTranscriptionPostProcessing: Effect.fn(
      "TextGeneration.generateTranscriptionPostProcessing",
    )(function (input) {
      return generate(
        "generateTranscriptionPostProcessing",
        input.modelSelection,
        input.projectId ?? null,
        input.cwd,
        (service, modelSelection) =>
          service.generateTranscriptionPostProcessing({ ...input, modelSelection }),
      );
    }),
    generateThreadTitle: Effect.fn("TextGeneration.generateThreadTitle")(function (input) {
      return generate(
        "generateThreadTitle",
        input.modelSelection,
        input.projectId,
        input.cwd,
        (textGeneration, modelSelection) =>
          Effect.gen(function* () {
            const linkedContext =
              input.linkedContext ??
              (yield* ThreadTitleLinks.resolveThreadTitleLinks(input).pipe(
                Effect.provideService(
                  SourceControlProviderRegistry.SourceControlProviderRegistry,
                  sourceControl,
                ),
              ));
            return yield* textGeneration.generateThreadTitle({
              ...input,
              linkedContext,
              modelSelection,
            });
          }),
      );
    }),
  });
});

export const layer = Layer.effect(TextGeneration, make).pipe(
  Layer.provideMerge(TextGenerators.layer),
);
