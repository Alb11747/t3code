import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { type UnifiedSettings } from "@t3tools/contracts/settings";
import { expect, it } from "vite-plus/test";
import { deriveProviderInstanceEntries } from "./providerInstances";
import {
  getAppModelOptionsForInstance,
  resolveAppModelSelectionForInstance,
} from "./modelSelection";

export function runModelSelectionForkSuite({
  provider,
  settingsWithProviderInstances,
}: {
  provider: (input: { instanceId: string; models: ReadonlyArray<string> }) => ServerProvider;
  settingsWithProviderInstances: () => UnifiedSettings;
}) {
  it("offers a model the hub answers with another only while it is the selection", () => {
    const claude = provider({
      instanceId: "claudeAgent",
      models: ["claude-opus-5-5", "claude-opus-4-7"],
    });
    const providers = [
      {
        ...claude,
        models: claude.models.map((model) =>
          model.slug === "claude-opus-4-7" ? { ...model, servedBy: "claude-opus-5-5" } : model,
        ),
      },
    ];
    const [entry] = deriveProviderInstanceEntries(providers);
    const settings = settingsWithProviderInstances();
    const slugs = (selected?: string) =>
      getAppModelOptionsForInstance(settings, entry!, selected).map((option) => option.slug);

    expect(slugs()).toEqual(["claude-opus-5-5"]);
    expect(slugs("claude-opus-4-7")).toEqual(["claude-opus-5-5", "claude-opus-4-7"]);
    // A thread already on the retired ID keeps it rather than silently switching models, also
    // when the user hid that ID from the picker before the hub answered it with another model.
    const hidden: UnifiedSettings = {
      ...settings,
      providerModelPreferences: {
        [ProviderInstanceId.make("claudeAgent")]: {
          hiddenModels: ["claude-opus-4-7"],
          modelOrder: [],
        },
      },
    };
    for (const current of [settings, hidden]) {
      for (const preserveUnavailableSelection of [false, true]) {
        expect(
          resolveAppModelSelectionForInstance(
            ProviderInstanceId.make("claudeAgent"),
            current,
            providers,
            "claude-opus-4-7",
            { preserveUnavailableSelection },
          ),
        ).toBe("claude-opus-4-7");
      }
    }
    expect(
      getAppModelOptionsForInstance(hidden, entry!, "claude-opus-4-7").map((option) => [
        option.slug,
        option.servedBy,
      ]),
    ).toEqual([
      ["claude-opus-5-5", undefined],
      ["claude-opus-4-7", "claude-opus-5-5"],
    ]);
  });
}
