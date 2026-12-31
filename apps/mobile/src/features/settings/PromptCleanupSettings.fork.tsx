import { useState } from "react";
import { TextInput, View } from "react-native";
import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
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
    return (
      <InstructionEditor
        key={JSON.stringify([
          key,
          targets.map((t) => [t.environment.environmentId, t.settings[key]]),
        ])}
        title={title}
        value={value}
        disabled={disabledFor(key)}
        save={(text) => write({ [key]: text })}
      />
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

function InstructionEditor({
  title,
  value,
  disabled,
  save,
}: {
  readonly title: string;
  readonly value: string | null;
  readonly disabled: boolean;
  readonly save: (text: string) => void;
}) {
  const m = useMessages();
  const [text, setText] = useState<string | null>(null);
  const description = value === null ? m(msg("Mixed")) : value || m(msg("Default"));
  const open = () => setText(value ?? "");
  const cancel = () => setText(null);
  if (text === null)
    return (
      <SettingsRow
        icon="doc.text"
        label={title}
        value={description}
        disabled={disabled}
        onPress={open}
      />
    );
  const trimmed = text.trim();
  const canSave = !disabled && !(value === null && !trimmed) && trimmed !== value;
  const commit = () => {
    if (!canSave) return;
    save(trimmed);
    cancel();
  };
  const hint = value === null ? m(msg("Mixed")) : m(msg("Clear to use the default instructions."));
  return (
    <View className="gap-2 px-4 py-3">
      <Text className="text-sm text-foreground-muted">{title}</Text>
      <TextInput
        accessibilityLabel={title}
        multiline
        autoFocus
        scrollEnabled
        textAlignVertical="top"
        readOnly={disabled}
        value={text}
        onChangeText={setText}
        placeholder={hint}
        placeholderTextColorClassName="accent-foreground-muted"
        className="max-h-40 min-h-24 min-w-0 font-sans text-base text-foreground"
      />
      <View className="flex-row flex-wrap items-center">
        <Button label={m(msg("Save"))} size="compact" disabled={!canSave} onPress={commit} />
        <Button label={m(msg("Cancel"))} size="compact" tone="text" onPress={cancel} />
      </View>
    </View>
  );
}
