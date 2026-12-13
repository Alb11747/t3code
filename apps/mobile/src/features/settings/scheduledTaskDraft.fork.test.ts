import { describe, expect, it } from "vite-plus/test";
import { scheduleDraftForTask, scheduleFromDraft } from "./scheduledTaskDraft";

describe("scheduleDraftForTask", () => {
  it.each([
    [undefined, undefined, null],
    ["UTC", undefined, "UTC"],
    ["America/Toronto", undefined, "America/Toronto"],
    // Clearing the field must send null: an omitted zone keeps the stored one.
    ["UTC", "", null],
  ])("saves stored timeZone %s edited to %s as %s", (stored, edited, sent) => {
    const schedule = {
      type: "fixed_time" as const,
      timeOfDay: "04:00",
      weekdays: [1, 3],
      ...(stored ? { timeZone: stored } : {}),
    };
    const draft = scheduleDraftForTask({ schedule });
    expect(
      scheduleFromDraft(edited === undefined ? draft : { ...draft, timeZone: edited }),
    ).toEqual({ ...schedule, timeZone: sent });
  });
});
