import { expect, it } from "vite-plus/test";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerConfig } from "@t3tools/contracts/server";
import { buildModelOptions } from "./modelOptions";

export function runModelOptionsForkSuite({
  provider,
  config,
}: {
  provider: ProviderInstanceId;
  config: ServerConfig;
}) {
  it("keeps a hidden stored ID the hub answers with another model, saying which", () => {
    const served = {
      ...config,
      providers: config.providers.map((entry) => ({
        ...entry,
        models: entry.models.map((model) =>
          model.slug === "hidden" ? { ...model, servedBy: "first" } : model,
        ),
      })),
    } as unknown as ServerConfig;
    const options = buildModelOptions(
      served,
      { instanceId: provider, model: "hidden" },
      provider,
      null,
    );
    expect(options.map((option) => option.selection.model)).toEqual([
      "second",
      "first",
      "custom",
      "hidden",
    ]);
    expect(options.find((option) => option.selection.model === "hidden")?.subtitle).toBe(
      "Answered by first",
    );
    // Not selected, it is not offered at all.
    expect(
      buildModelOptions(served, null, provider, null).map((option) => option.selection.model),
    ).toEqual(["second", "first", "custom"]);
  });
}
