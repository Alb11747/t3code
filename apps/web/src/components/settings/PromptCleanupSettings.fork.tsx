import {
  DEFAULT_PROMPT_CLEANUP_INSTRUCTIONS,
  DEFAULT_PROMPT_WRITING_INSTRUCTIONS,
} from "@t3tools/contracts/promptAssist.fork";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { useGT } from "gt-react";
import { ChevronRightIcon } from "lucide-react";
import { useRef, useState } from "react";

import { updateClientSettings, useClientSettings } from "../../hooks/useSettings";
import { Collapsible, CollapsiblePanel, CollapsibleTrigger } from "../ui/collapsible";
import { Textarea } from "../ui/textarea";
import { ScopedSwitch } from "./ScopedSwitch";
import {
  SettingResetButton,
  SettingsRow,
  useSettingsSearchTarget,
  useSettingsSearchTargetId,
} from "./settingsLayout";
import { useSettingsScope } from "./SettingsScopeContext";
import { useSearchableSetting } from "./settingsSearch";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useUpdateScopedSettings,
} from "./useScopedSettings";
import { DeviceEditorLock, DictionaryEditor, ModelOverrideRow } from "./VoiceSettingsPanel";

const {
  promptCleanupModelSelection,
  promptCleanupInstructions,
  promptWritingInstructions,
  promptCleanupUsesChat,
  promptCleanupProtectsCode,
} = DEFAULT_SERVER_SETTINGS;

/** What Restore defaults puts back. The dictionary is the user's own data and stays. */
export const PROMPT_CLEANUP_DEFAULTS = {
  promptCleanupModelSelection,
  promptCleanupInstructions,
  promptWritingInstructions,
  promptCleanupUsesChat,
  promptCleanupProtectsCode,
};

/** One collapsed row holding everything about the composer's Clean up and Help me write. */
export function PromptCleanupSettings() {
  const { id, title } = useSearchableSetting()("prompt-cleanup");
  const { connectedEnvironments } = useSettingsScope();
  const targetRef = useSettingsSearchTarget<HTMLDivElement>(id);
  const searchTargetId = useSettingsSearchTargetId();
  const [open, setOpen] = useState(searchTargetId === id);
  const [seenTargetId, setSeenTargetId] = useState(searchTargetId);
  if (seenTargetId !== searchTargetId) {
    setSeenTargetId(searchTargetId);
    if (searchTargetId === id) setOpen(true);
  }
  const supported = connectedEnvironments.some(
    ({ serverConfig }) => serverConfig?.environment.capabilities.promptCleanup === true,
  );
  if (!supported) return null;
  return (
    <Collapsible open={open} onOpenChange={setOpen} id={id} ref={targetRef} tabIndex={-1}>
      <CollapsibleTrigger className="group flex min-h-11 w-full items-center gap-2 px-3 text-left text-sm font-medium outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring sm:px-4">
        <ChevronRightIcon
          aria-hidden
          className="size-3.5 shrink-0 text-muted-foreground transition-transform duration-150 group-data-panel-open:rotate-90 motion-reduce:transition-none"
        />
        {title}
      </CollapsibleTrigger>
      <CollapsiblePanel>
        <div className="border-t border-border/50 *:not-first:border-t *:not-first:border-border/50 [&_[data-slot=settings-row]]:rounded-none">
          <PromptCleanupRows />
        </div>
      </CollapsiblePanel>
    </Collapsible>
  );
}

/** The model for suggestions the user asks for. Automatic ones come from the thread's provider. */
export function PromptSuggestionModelRow() {
  const gt = useGT();
  const { connectedEnvironments } = useSettingsScope();
  const supported = connectedEnvironments.some(
    ({ serverConfig }) => serverConfig?.environment.capabilities.promptSuggestionRequest === true,
  );
  if (!supported) return null;
  return (
    <ModelOverrideRow
      settingKey="promptSuggestionModelSelection"
      title={gt`Model for requested suggestions`}
      description={gt`Reads the last few messages when you ask for a suggestion with the shortcut or command palette. When disabled, use the model for thread titles.`}
      switchLabel={gt`Use a separate model for requested suggestions`}
      notSavedTitle={gt`Suggestion model not saved`}
    />
  );
}

function PromptCleanupRows() {
  const gt = useGT();
  const settings = useScopedSettings();
  const update = useUpdateScopedSettings();
  const { connectedEnvironments } = useSettingsScope();
  const writes = connectedEnvironments.some(
    ({ serverConfig }) => serverConfig?.environment.capabilities.promptHelper === true,
  );
  const words = useClientSettings(({ speechCustomWords }) => speechCustomWords);
  return (
    <>
      <ModelOverrideRow
        settingKey="promptCleanupModelSelection"
        title={gt`Clean up model`}
        description={gt`Fixes typos and wording in a draft when you choose Clean up. When disabled, use the model for thread titles.`}
        switchLabel={gt`Use a separate Clean up model`}
        notSavedTitle={gt`Clean up model not saved`}
      />
      <InstructionsRow
        settingKey="promptCleanupInstructions"
        title={gt`Clean up instructions`}
        description={gt`The whole prompt for Clean up. Your text replaces the default.`}
        resetLabel={gt`Reset Clean up instructions to default`}
        standard={DEFAULT_PROMPT_CLEANUP_INSTRUCTIONS}
      />
      {writes ? (
        <InstructionsRow
          settingKey="promptWritingInstructions"
          title={gt`Help me write instructions`}
          description={gt`How the thread's agent writes your message and when it asks you something. Your text replaces the default.`}
          resetLabel={gt`Reset Help me write instructions to default`}
          standard={DEFAULT_PROMPT_WRITING_INSTRUCTIONS}
        />
      ) : null}
      <SettingsRow
        serverScoped
        settingKeys={["promptCleanupUsesChat"]}
        title={gt`Use recent chat`}
        description={gt`Helps Clean up understand names and references. Sends a short excerpt of the chat to the Clean up model's provider.`}
        control={
          <ScopedSwitch
            settingKeys={["promptCleanupUsesChat"]}
            aria-label={gt`Use recent chat`}
            checked={settings.promptCleanupUsesChat}
            onCheckedChange={(checked) => update({ promptCleanupUsesChat: Boolean(checked) })}
          />
        }
      />
      <SettingsRow
        serverScoped
        settingKeys={["promptCleanupProtectsCode"]}
        title={gt`Protect code, links and paths`}
        description={gt`Clean up leaves them exactly as you typed them.`}
        control={
          <ScopedSwitch
            settingKeys={["promptCleanupProtectsCode"]}
            aria-label={gt`Protect code, links and paths`}
            checked={settings.promptCleanupProtectsCode}
            onCheckedChange={(checked) => update({ promptCleanupProtectsCode: Boolean(checked) })}
          />
        }
      />
      <SettingsRow
        devicePreference
        title={gt`Personal dictionary`}
        description={gt`Words Clean up keeps as you spell them. Voice and spellcheck use the same list. Saved on this device.`}
      >
        <div className="mt-3 pb-2">
          <DeviceEditorLock>
            <DictionaryEditor
              label={gt`dictionary`}
              words={words}
              onChange={(next) => void updateClientSettings({ speechCustomWords: next })}
            />
          </DeviceEditorLock>
        </div>
      </SettingsRow>
    </>
  );
}

function InstructionsRow({
  settingKey,
  title,
  description,
  resetLabel,
  standard,
}: {
  readonly settingKey: "promptCleanupInstructions" | "promptWritingInstructions";
  readonly title: string;
  readonly description: string;
  readonly resetLabel: string;
  /** The text an empty setting stands for. */
  readonly standard: string;
}) {
  const gt = useGT();
  const saved = useScopedSettings((settings) => settings[settingKey]);
  const mixed = useScopedSettingsMixed([settingKey]);
  const update = useUpdateScopedSettings();
  const { targets } = useSettingsScope();
  const scopeKey = targets.map(({ environmentId }) => environmentId).join(",");
  const edited = useRef(false);
  return (
    <SettingsRow
      serverScoped
      settingKeys={[settingKey]}
      title={title}
      description={description}
      resetAction={
        mixed || saved !== "" ? (
          <SettingResetButton ariaLabel={resetLabel} onClick={() => update({ [settingKey]: "" })} />
        ) : null
      }
    >
      <div className="mt-3 max-w-2xl pb-3.5">
        <Textarea
          key={`${scopeKey}:${mixed}:${saved}`}
          aria-label={title}
          rows={6}
          defaultValue={mixed ? "" : saved || standard}
          placeholder={
            mixed ? gt`Mixed. Enter instructions to apply to all selected targets.` : undefined
          }
          onChange={() => {
            edited.current = true;
          }}
          onBlur={(event) => {
            if (!edited.current) return;
            edited.current = false;
            const typed = event.target.value.trim();
            const next = typed === standard ? "" : typed;
            if (mixed || next !== saved) update({ [settingKey]: next });
            // An emptied field means the default, which has to show again.
            if (next === "") event.target.value = standard;
          }}
        />
      </div>
    </SettingsRow>
  );
}
