// Fork: T3's settings tools over a case's settings.json, with T3's own policy and refusal text, so
// a read after an update shows the update.
import { agentSettingsRejection } from "../../apps/server/src/agentSettings.fork.ts";
import { applyMergePatch } from "../../apps/server/src/agentSettingsPolicy.fork.ts";

type Answer = { readonly result: unknown } | { readonly error: string };

const isRecord = (value: unknown): value is Readonly<Record<string, unknown>> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

const fakes = new WeakMap<object, (name: string, input: unknown) => Answer | undefined>();

/** Answers `t3_settings_read` and `t3_settings_update` for this sample; undefined for other tools. */
export const answerSettingsTool = (
  sample: object,
  files: unknown,
  name: string,
  input: unknown,
): Answer | undefined => {
  let fake = fakes.get(sample);
  if (fake === undefined) {
    const file = Object.entries(isRecord(files) ? files : {}).find(([path]) =>
      path.endsWith("/.t3/userdata/settings.json"),
    );
    let current: unknown = typeof file?.[1] === "string" ? JSON.parse(file[1]) : {};
    fake = (tool, args) => {
      const params = isRecord(args) ? args : {};
      if (tool === "t3_settings_read") {
        let value = current;
        const path = Array.isArray(params.path) ? params.path.map(String) : [];
        for (const [index, key] of path.entries()) {
          if (!isRecord(value) || !Object.hasOwn(value, key)) {
            return {
              error: `${path.slice(0, index + 1).join(".")} is not set. Nothing was changed.`,
            };
          }
          value = value[key];
        }
        return { result: { value } };
      }
      if (tool === "t3_settings_update") {
        const refusal = agentSettingsRejection(current, params.patch);
        if (refusal !== undefined) return { error: refusal.message };
        current = applyMergePatch(current, params.patch);
        return { result: { changed: params.patch } };
      }
      return undefined;
    };
    fakes.set(sample, fake);
  }
  return fake(name, input);
};
