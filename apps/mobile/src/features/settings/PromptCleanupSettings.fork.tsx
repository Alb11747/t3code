import { appAtomRegistry } from "../../state/atom-registry";
import { serverEnvironment } from "../../state/server";
import type { ServerSettings, ServerSettingsPatch } from "@t3tools/contracts/settings";
import {
  promptCleanupModels,
  promptSettingsEditor,
} from "@t3tools/client-runtime/mobile-prompt-assist";
import { useAtomValue } from "@effect/atom-react";
import { msg, useMessages } from "gt-react-native";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { mobilePreferencesAtom, saveMobilePreferences } from "../../state/preferences";
import { useAtomCommand } from "../../state/use-atom-command";
import * as Dialog from "../../components/ui/Dialog";
import { SettingsRow } from "./components/SettingsRow";
import { SettingsSwitchRow } from "./components/SettingsSwitchRow";
import { SettingsSection } from "./components/SettingsSection";
import { type ScopedMobileSettingsTarget, uniformMobileSetting } from "./settings-scoped-server";
export function PromptCleanupSettings({
  targets,
  write,
  disabledFor,
}: {
  readonly targets: ReadonlyArray<ScopedMobileSettingsTarget>;
  readonly write: (patch: ServerSettingsPatch) => void;
  readonly disabledFor: (key: keyof ServerSettings) => boolean;
}) {
  const m = useMessages();
  const confirmText = m(msg("Save"));
  const preferences = useAtomValue(mobilePreferencesAtom);
  const words = AsyncResult.isSuccess(preferences)
    ? (preferences.value.speechCustomWords ?? [])
    : null;
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const ui = {
    alert: Dialog.alert,
    prompt: (
      title: string,
      initialValue: string,
      message: string,
      onConfirm: (text: string) => void,
    ) => void Dialog.prompt({ title, message, initialValue, confirmText, onConfirm }),
    choose: (title: string, choices: ReadonlyArray<string>, accept: (index: number) => void) =>
      void Dialog.choose(
        title,
        choices.map((text, index) => ({ text, onPress: () => accept(index) })),
      ),
  };
  const editor = promptSettingsEditor(m, ui);
  const configs = targets.map((t) => t.environment.serverConfig);
  if (!configs.length || !configs.every((config) => config.environment.capabilities.promptCleanup))
    return null;
  const uniform = <K extends keyof ServerSettings>(key: K) => uniformMobileSetting(targets, key);
  const row = (title: string, value: string, disabled: boolean, onPress: () => void) => (
    <SettingsRow
      icon="doc.text"
      label={title}
      value={value}
      disabled={disabled}
      onPress={onPress}
    />
  );
  const instructions = (
    key: "promptWritingInstructions" | "promptCleanupInstructions",
    title: string,
  ) => {
    const value = uniform(key);
    return row(
      title,
      value === null ? m(msg("Mixed")) : value || m(msg("Default")),
      disabledFor(key),
      () =>
        ui.prompt(title, value ?? "", m(msg("Clear to use the default instructions.")), (text) =>
          write({ [key]: text.trim() }),
        ),
    );
  };
  const toggle = (
    key: "promptCleanupProtectsCode" | "promptCleanupUsesChat",
    title: string,
    description: string,
  ) => {
    const onChange = (value: boolean) => write({ [key]: value });
    return (
      <SettingsSwitchRow
        icon="doc.text"
        label={title}
        subtitle={description}
        value={uniform(key)}
        disabled={disabledFor(key)}
        onValueChange={onChange}
      />
    );
  };
  const model = targets[0]?.settings.promptCleanupModelSelection ?? null;
  const mixed = targets.some(
    (t) =>
      JSON.stringify(t.settings.promptCleanupModelSelection) !==
      JSON.stringify(targets[0]?.settings.promptCleanupModelSelection),
  );
  return (
    <SettingsSection title={m(msg("Prompt cleanup"))}>
      {row(
        m(msg("Clean up model")),
        mixed ? m(msg("Mixed")) : editor.modelName(model),
        disabledFor("promptCleanupModelSelection"),
        () =>
          editor.editModel(
            promptCleanupModels(
              targets.map(
                ({ environment }) =>
                  appAtomRegistry.get(
                    serverEnvironment.providersValueAtom(environment.environmentId),
                  ) ?? [],
              ),
            ),
            (selection) => write({ promptCleanupModelSelection: selection }),
          ),
      )}
      {instructions("promptCleanupInstructions", m(msg("Clean up instructions")))}
      {configs.every((config) => config.environment.capabilities.promptHelper)
        ? instructions("promptWritingInstructions", m(msg("Help me write instructions")))
        : null}
      {toggle(
        "promptCleanupUsesChat",
        m(msg("Use recent chat")),
        m(msg("Sends a short excerpt of the chat to the Clean up model's provider.")),
      )}
      {toggle(
        "promptCleanupProtectsCode",
        m(msg("Protect code, links and paths")),
        m(msg("Clean up leaves them exactly as you typed them.")),
      )}
      {words
        ? row(editor.dictionary, words.length + " / 100", false, () =>
            editor.editWords(words, (next) => void savePreferences({ speechCustomWords: next })),
          )
        : null}
    </SettingsSection>
  );
}
