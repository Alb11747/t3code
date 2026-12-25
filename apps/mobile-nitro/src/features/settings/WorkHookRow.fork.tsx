import { AuthProvidersManageScope } from "@t3tools/contracts/auth";
import type { ServerSettingsPatch } from "@t3tools/contracts/settings";
import { msg } from "gt-i18n";

import { useMessages } from "../../i18n/messages.ts";
import { readEnvironmentScope } from "../../state/server.ts";
import { prompt } from "../../ui/uikit.ts";
import { ChoiceRow } from "./controls.tsx";
import { type ScopedMobileSettingsTarget, uniformMobileSetting } from "./scopedServerSettings.ts";

/** apps/mobile's WorkHookRow: the file that decides whether an agent may start work. */
export function WorkHookRow(props: {
  readonly targets: ReadonlyArray<ScopedMobileSettingsTarget>;
  readonly disabled: boolean;
  readonly write: (patch: ServerSettingsPatch) => void;
}) {
  const m = useMessages();
  const { targets, write } = props;
  // An older server would drop the path without an error.
  if (
    !targets.every(
      ({ environment }) => environment.serverConfig.environment.capabilities.agentWorkHook,
    )
  )
    return null;
  const path = uniformMobileSetting(targets, "agentWorkHook");
  const edit = async () => {
    const value = await prompt({
      title: m(msg("Work hook file")),
      initialValue: path ?? "",
      confirmText: m(msg("Save")),
    });
    const next = value?.trim();
    if (next !== undefined && next !== (path ?? "")) write({ agentWorkHook: next });
  };
  const help = m(
    msg(
      "A JavaScript file on this server's machine that decides whether an agent or a schedule may start work on a model. Messages you send in the app and notices about finished work always run. Leave empty to turn it off.",
    ),
  );
  const shown = path === null ? m(msg("Mixed")) : path || m(msg({ context: "setting state" })`Off`);
  return (
    <ChoiceRow
      title={m(msg("Work hook file"))}
      description={`${shown}\n${help}`}
      selected={false}
      disabled={
        props.disabled ||
        !targets.every(({ environment }) =>
          readEnvironmentScope(environment.environmentId, AuthProvidersManageScope),
        )
      }
      onPress={() => void edit()}
    />
  );
}
