import { expect, it } from "vite-plus/test";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderOptionDescriptor, ProviderOptionSelection } from "@t3tools/contracts/model";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { getComposerFastModeToggle } from "./composerProviderState";

export function runComposerProviderStateForkSuite({
  selectDescriptor,
  booleanDescriptor,
  modelWith,
  selections,
  MODEL,
}: {
  selectDescriptor: (
    id: string,
    options: ReadonlyArray<{ id: string; label: string; isDefault?: boolean }>,
  ) => ProviderOptionDescriptor;
  booleanDescriptor: (id: string, currentValue: boolean) => ProviderOptionDescriptor;
  modelWith: (
    descriptors: ReadonlyArray<ProviderOptionDescriptor>,
  ) => ReadonlyArray<ServerProviderModel>;
  selections: (
    ...entries: Array<[string, string | boolean]>
  ) => ReadonlyArray<ProviderOptionSelection>;
  MODEL: string;
}) {
  function toggle(
    provider: string,
    descriptors: ReadonlyArray<ProviderOptionDescriptor>,
    modelOptions?: ReadonlyArray<ProviderOptionSelection>,
  ) {
    return getComposerFastModeToggle({
      provider: ProviderDriverKind.make(provider),
      instanceId: ProviderInstanceId.make(provider),
      model: MODEL,
      models: modelWith(descriptors),
      modelOptions,
      includePlanAgent: true,
    });
  }
  const option = (id: string, label: string, isDefault = false) => ({
    id,
    label,
    ...(isDefault ? { isDefault } : {}),
  });
  const standardTier = option("default", "Standard", true);
  const fastTier = option("priority", "Fast");
  const ultrafastTier = option("ultrafast", "Ultrafast");

  it("flips fastMode, treating a provider-default true as off", () => {
    const descriptors = [
      selectDescriptor("effort", [option("high", "High", true)]),
      booleanDescriptor("fastMode", true),
    ];
    expect(toggle("claudeAgent", descriptors)).toStrictEqual(
      selections(["effort", "high"], ["fastMode", true]),
    );
    expect(toggle("claudeAgent", descriptors, selections(["fastMode", true]))).toStrictEqual(
      selections(["effort", "high"], ["fastMode", false]),
    );
  });

  it.each([
    ["Standard, Fast, and Ultrafast", [standardTier, fastTier, ultrafastTier]],
    ["Standard and Fast", [standardTier, fastTier]],
    ["Standard and Ultrafast", [standardTier, ultrafastTier]],
  ] as const)("cycles through %s when those tiers are available", (_label, options) => {
    const tiers = [selectDescriptor("serviceTier", options)];
    const [first] = options;
    let modelOptions = selections(["serviceTier", first.id]);
    for (const next of [...options.slice(1), first]) {
      const expected = selections(["serviceTier", next.id]);
      expect(toggle("codex", tiers, modelOptions)).toStrictEqual(expected);
      modelOptions = expected;
    }
  });

  it("does nothing for a model without a speed option", () => {
    expect(
      toggle("codex", [selectDescriptor("reasoningEffort", [option("high", "High")])]),
    ).toBeNull();
  });
}
