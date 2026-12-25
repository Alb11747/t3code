import { ProjectId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type { ServerConfig } from "@t3tools/contracts/server";
import { expect, it } from "vite-plus/test";
import { scheduleFromDraft, taskToDraft } from "./scheduledTasksSettings.logic";
export function runForkTimeZones({ legacyTask }: { legacyTask: ScheduledTask }) {
  it.each([
    [undefined, undefined, null],
    ["UTC", undefined, "UTC"],
    ["America/Toronto", undefined, "America/Toronto"],
    ["UTC", " Asia/Tokyo ", "Asia/Tokyo"],
    // Clearing the field must send null: an omitted zone keeps the stored one.
    ["UTC", "", null],
  ])("saves stored timeZone %s edited to %s as %s", (stored, edited, sent) => {
    const schedule = {
      type: "fixed_time" as const,
      timeOfDay: "04:00",
      weekdays: [1, 3],
      ...(stored ? { timeZone: stored } : {}),
    };
    const draft = taskToDraft({ ...legacyTask, schedule });
    expect(
      scheduleFromDraft(edited === undefined ? draft : { ...draft, timeZone: edited }),
    ).toEqual({ ...schedule, timeZone: sent });
  });
}

export function runForkRetiredModel({
  config,
  instanceId,
  projectId,
  resolve,
}: {
  config: ServerConfig;
  instanceId: ProviderInstanceId;
  projectId: ProjectId;
  resolve: (
    value: ServerConfig,
    project: {
      id: ProjectId;
      defaultModelSelection: { instanceId: ProviderInstanceId; model: string };
    } | null,
  ) => unknown;
}) {
  it("keeps a retired default the hub still answers but never falls back to one", () => {
    const retired = { instanceId, model: "retired-model" };
    const withRetired = (catalogDefault: boolean) =>
      ({
        ...config,
        settings: { ...config.settings, defaultModelSelection: null },
        providers: config.providers.map((provider) => ({
          ...provider,
          models: [
            {
              slug: "retired-model",
              name: "Retired",
              isCustom: false,
              isLegacy: true,
              servedBy: "first-model",
              ...(catalogDefault ? { isDefault: true } : {}),
              capabilities: null,
            },
            ...provider.models.map(({ isDefault: _isDefault, ...model }) => model),
          ],
        })),
      }) as unknown as ServerConfig;
    expect(resolve(withRetired(false), { id: projectId, defaultModelSelection: retired })).toEqual(
      retired,
    );
    expect(resolve(withRetired(true), null)).toEqual({ instanceId, model: "first-model" });
  });
}
