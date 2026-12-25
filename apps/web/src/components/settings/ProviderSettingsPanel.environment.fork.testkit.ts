import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ReactNode } from "react";
import { expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";
import "~/index.css";
import { render } from "../../../test/render";

export function runProviderSettingsPanelEnvironmentBrowserForkSuite({
  setup,
  setProviders,
  provider,
  panel,
  codexId,
}: {
  setup: () => Promise<void>;
  setProviders: (providers: readonly ServerProvider[]) => Promise<unknown>;
  provider: () => ServerProvider;
  panel: (options: { targetInstanceId: ProviderInstanceId }) => ReactNode;
  codexId: ProviderInstanceId;
}) {
  it("opens Codex settings with the retired exhaustion selector removed", async () => {
    await setup();
    await setProviders([provider()]);
    await using _screen = await render(panel({ targetInstanceId: codexId }));
    await expect
      .element(page.getByRole("combobox", { name: "Exhaustion mode" }))
      .not.toBeInTheDocument();
  });
}
