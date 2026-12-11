import { MIN_PROJECT_AUTO_COMPACT_LIMIT } from "@t3tools/contracts";
import { useGT } from "gt-react";
import type { KeyboardEvent } from "react";

import { Input } from "../ui/input";
import { toastManager } from "../ui/toast";
import { SettingsRow } from "./settingsLayout";
import {
  useClearScopedSettings,
  useScopedSettings,
  useUpdateScopedSettings,
} from "./useScopedSettings";

const DRIVERS = ["claudeAgent", "codex"] as const;

/** Fork: a project's default compaction limit per provider, for threads that set none. */
// Gap: a write replaces the whole map, so across several environments with different values,
// editing one provider copies this target's other provider to the rest.
export function ProjectAutoCompactLimitsRow() {
  const gt = useGT();
  const limits = useScopedSettings((settings) => settings.defaultAutoCompactLimits);
  const updateSettings = useUpdateScopedSettings();
  const clearSettings = useClearScopedSettings();
  const labels = { claudeAgent: gt`Claude`, codex: gt`Codex` };

  const commit = (driver: (typeof DRIVERS)[number], input: HTMLInputElement) => {
    const text = input.value.trim();
    const saved = limits[driver];
    if (text === (saved === undefined ? "" : String(saved))) return;
    // React Compiler can't lower a computed key in a destructuring pattern.
    const rest = Object.fromEntries(Object.entries(limits).filter(([key]) => key !== driver));
    // With no provider left, the project's override is removed.
    if (text === "")
      return Object.keys(rest).length === 0
        ? clearSettings(["defaultAutoCompactLimits"])
        : updateSettings({ defaultAutoCompactLimits: rest });
    const limit = Number(text);
    if (!Number.isSafeInteger(limit) || limit < MIN_PROJECT_AUTO_COMPACT_LIMIT) {
      input.value = saved === undefined ? "" : String(saved);
      toastManager.add({
        type: "error",
        title: gt`Compaction limit not saved`,
        description: gt`Use a whole number of tokens, at least ${MIN_PROJECT_AUTO_COMPACT_LIMIT.toLocaleString()}.`,
      });
      return;
    }
    updateSettings({ defaultAutoCompactLimits: { ...rest, [driver]: limit } });
  };

  return (
    <SettingsRow
      serverScoped
      settingKeys={["defaultAutoCompactLimits"]}
      title={gt`Compaction limit`}
      description={gt`Tokens at which this project's threads compact when they set no limit of their own. Empty uses the provider's setting.`}
      control={
        <div className="flex items-center gap-3">
          {DRIVERS.map((driver) => (
            <label key={driver} className="flex items-center gap-1.5 text-sm text-muted-foreground">
              {labels[driver]}
              <Input
                // Remounts with the saved value when it changes elsewhere.
                key={`${driver}:${limits[driver] ?? ""}`}
                className="w-28"
                // Text, not number: a number input reports invalid text as "", which would clear it.
                inputMode="numeric"
                defaultValue={limits[driver] ?? ""}
                aria-label={gt`${labels[driver]} compaction limit`}
                placeholder={gt({ context: "uses the provider's setting" })`Default`}
                onBlur={(event) => commit(driver, event.currentTarget)}
                onKeyDown={(event: KeyboardEvent<HTMLInputElement>) => {
                  if (event.key === "Enter") event.currentTarget.blur();
                }}
              />
            </label>
          ))}
        </div>
      }
    />
  );
}
