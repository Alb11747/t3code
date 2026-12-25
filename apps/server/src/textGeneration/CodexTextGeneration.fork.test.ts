// Fork: TextGeneration's preflight across Codex plan-only, credits, admission and fallback states.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { DEFAULT_TEXT_GENERATION_MODEL_BY_PROVIDER } from "@t3tools/contracts/model";
import { ProjectId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { expect } from "vite-plus/test";

import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as AdmissionProbe from "../usage/CodexAdmissionProbe.fork.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as TextGeneration from "./TextGeneration.ts";
import * as TextGenerators from "./TextGenerators.ts";

const PREFLIGHT_PRIMARY_STATES = [
  "ready",
  "paused",
  "plan quota blocked, fallback disabled for project",
  "credits allowed",
  "credits allowed, usage limited",
  "credits allowed, paid fallback exhausted",
  "pending",
  "full bar without rate limit",
  "backend rate limited",
  "not installed",
  "not installed, fallback disabled for project",
  "not installed, limited Codex fallback",
  "not installed, fallback model cannot generate text",
  "signed out",
  "signed out, fallback failed",
  "cannot generate text",
  "model cannot generate text",
  "disabled",
  "disabled, thread default model cannot generate text",
  "disabled, fallback disabled for project",
] as const;

it.effect.each(PREFLIGHT_PRIMARY_STATES)("text generation preflight: %s", (primaryState) =>
  Effect.gen(function* () {
    const primary = ProviderInstanceId.make("codex");
    const fallback = ProviderInstanceId.make("claude_work");
    const alternate = ProviderInstanceId.make("codex_backup");
    const hasLimitedAlternate = primaryState === "not installed, limited Codex fallback";
    const projectId = ProjectId.make("project-a");
    const selection = {
      instanceId: primary,
      model: "chat-model",
      options: [{ id: "effort", value: "high" }],
    };
    const threadDefault = {
      instanceId: fallback,
      model: "z-ai/glm-5.3-flash",
      options: [{ id: "thinking", value: false }],
    };
    const calls: ModelSelection[] = [];
    const availableIds = hasLimitedAlternate ? [primary, alternate, fallback] : [primary, fallback];
    const instances: ProviderInstance[] = availableIds.map((instanceId) => {
      const driver = ProviderDriverKind.make(instanceId === fallback ? "claudeAgent" : "codex");
      const backendLimited =
        instanceId === primary &&
        (primaryState === "backend rate limited" ||
          primaryState === "credits allowed, usage limited" ||
          primaryState === "plan quota blocked, fallback disabled for project");
      const paidFallbackExhausted =
        instanceId === alternate ||
        (instanceId === primary && primaryState === "credits allowed, paid fallback exhausted");
      const creditsAllowed = instanceId === primary && primaryState === "credits allowed";
      const hasUsageSnapshot =
        backendLimited ||
        paidFallbackExhausted ||
        creditsAllowed ||
        (instanceId === primary && primaryState === "full bar without rate limit");
      const snapshot: ServerProvider = {
        instanceId,
        driver,
        enabled: true,
        installed: true,
        status: "ready",
        auth: { status: "authenticated" },
        version: null,
        checkedAt: "1970-01-01T00:00:00Z",
        models: [],
        slashCommands: [],
        skills: [],
        ...(primaryState === "pending" && instanceId === primary
          ? { installed: false, status: "warning", auth: { status: "unknown" } }
          : {}),
        ...(primaryState.startsWith("not installed") && instanceId === primary
          ? { installed: false, status: "error", auth: { status: "unknown" } }
          : {}),
        ...(primaryState.startsWith("signed out") && instanceId === primary
          ? { status: "error", auth: { status: "unauthenticated" } }
          : {}),
        ...(primaryState === "signed out, fallback failed" && instanceId === fallback
          ? { status: "error", auth: { status: "unknown" } }
          : {}),
        ...(primaryState === "cannot generate text" && instanceId === primary
          ? { supportsTextGeneration: false }
          : {}),
        ...(primaryState === "model cannot generate text" && instanceId === primary
          ? {
              models: [
                {
                  slug: selection.model,
                  name: selection.model,
                  isCustom: false,
                  supportsTextGeneration: false,
                  capabilities: null,
                },
              ],
            }
          : {}),
        ...((primaryState === "not installed, fallback model cannot generate text" ||
          primaryState === "disabled, thread default model cannot generate text") &&
        instanceId === fallback
          ? {
              models: [
                {
                  slug: threadDefault.model,
                  name: threadDefault.model,
                  isCustom: true,
                  supportsTextGeneration: false,
                  capabilities: null,
                },
              ],
            }
          : {}),
        ...(primaryState.startsWith("disabled") && instanceId === primary
          ? { enabled: false, status: "disabled" }
          : {}),
        ...(hasUsageSnapshot
          ? {
              usageLimits: {
                checkedAt: "1970-01-01T00:00:00Z",
                windows: [{ id: "session", kind: "session", label: "Session", usedPercent: 100 }],
                ...(backendLimited ? { rateLimitReached: true } : {}),
                ...(paidFallbackExhausted || creditsAllowed
                  ? {
                      usageCredits: {
                        hasCredits: creditsAllowed,
                        unlimited: false,
                        balance: creditsAllowed ? 20 : 0,
                      },
                    }
                  : {}),
              },
            }
          : {}),
      };
      return {
        instanceId,
        driverKind: driver,
        continuationIdentity: { driverKind: driver, continuationKey: instanceId },
        displayName: undefined,
        enabled: true,
        snapshot: { getSnapshot: Effect.succeed(snapshot) } as ProviderInstance["snapshot"],
        orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
        textGeneration: TextGeneration.TextGeneration.of({
          generateCommitMessage: () => Effect.die("unused"),
          generatePrContent: () => Effect.die("unused"),
          generateBranchName: () => Effect.die("unused"),
          generateReviewGuide: () => Effect.die("unused"),
          generateTranscriptionPostProcessing: () => Effect.die("unused"),
          generateThreadTitle: (input) =>
            Effect.sync(() => {
              calls.push(input.modelSelection);
              return { title: "Generated title" };
            }),
        }),
      };
    });
    const broker = Layer.effectDiscard(
      Effect.gen(function* () {
        const admission = yield* AdmissionProbe.CodexAdmissionProbe;
        for (const item of instances.filter((instance) => instance.driverKind === "codex")) {
          const snapshot = yield* item.snapshot.getSnapshot;
          const limits = snapshot.usageLimits;
          if (!limits) continue;
          yield* admission.register(item.instanceId, {
            route: () => Effect.succeed({ kind: "configured", baseUrl: null }),
            key: item.instanceId,
            configuration: "fixture",
            epoch: Effect.succeed("login"),
            read: () =>
              Effect.succeed({
                usageLimits: limits,
                auth: { email: `${item.instanceId}@example.test`, workspaceId: item.instanceId },
              }),
          });
        }
      }),
    ).pipe(Layer.provideMerge(AdmissionProbe.layer.pipe(Layer.provide(NodeCrypto.layer))));
    const services = yield* Layer.build(
      Layer.mergeAll(
        Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
          listInstances: Effect.succeed(instances),
          getInstance: (id) =>
            Effect.succeed(instances.find((instance) => instance.instanceId === id)),
        }),
        ServerSettings.layerTest({
          codexPaused: primaryState === "paused",
          codexPlanUsageOnly: !hasLimitedAlternate && !primaryState.startsWith("credits allowed"),
          providerInstances: {
            ...(hasLimitedAlternate
              ? { [alternate]: { driver: ProviderDriverKind.make("codex"), config: {} } }
              : {}),
            [fallback]: {
              driver: ProviderDriverKind.make("claudeAgent"),
              config: { customModels: [threadDefault.model] },
            },
          },
          defaultModelSelection: threadDefault,
          ...(primaryState.endsWith("fallback disabled for project")
            ? {
                projectSettingsOverrides: {
                  [projectId]: { providerInstances: { [fallback]: { enabled: false } } },
                },
              }
            : {}),
        }),
        Layer.mock(TextGenerators.TextGenerators)({ runner: () => Effect.undefined }),
        ThreadUsage.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              broker,
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.forEach(
                  instances,
                  (instance) => instance.snapshot.getSnapshot,
                ),
                streamChanges: Stream.never,
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.succeed([]),
                streamChanges: Stream.never,
              }),
            ),
          ),
        ),
        Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
          resolveLink: () => Effect.die("unused"),
        }),
        ProviderInstallationGate.layer,
      ),
    );
    const service = yield* TextGeneration.make.pipe(Effect.provide(services));
    const generated = yield* service
      .generateThreadTitle({
        cwd: "/tmp",
        message: "hello",
        linkedContext: "",
        modelSelection:
          primaryState === "disabled, thread default model cannot generate text"
            ? threadDefault
            : selection,
        projectId,
      })
      .pipe(Effect.exit);
    if (
      primaryState === "disabled, fallback disabled for project" ||
      primaryState === "paused" ||
      primaryState === "plan quota blocked, fallback disabled for project"
    ) {
      expect(Exit.isFailure(generated)).toBe(true);
      expect(calls).toEqual([]);
      return;
    }
    expect(generated).toEqual(Exit.succeed({ title: "Generated title" }));
    expect(calls).toEqual([
      primaryState === "ready" ||
      primaryState === "credits allowed" ||
      primaryState === "full bar without rate limit" ||
      primaryState === "pending" ||
      primaryState === "not installed, fallback disabled for project" ||
      primaryState === "signed out, fallback failed"
        ? selection
        : primaryState === "not installed, fallback model cannot generate text" ||
            primaryState === "disabled, thread default model cannot generate text"
          ? {
              instanceId: fallback,
              model:
                DEFAULT_TEXT_GENERATION_MODEL_BY_PROVIDER[ProviderDriverKind.make("claudeAgent")],
            }
          : threadDefault,
    ]);
  }),
);
