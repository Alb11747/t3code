import { expect, it } from "vite-plus/test";
import { ForwardCompatibleArray } from "./baseSchemas.ts";
import * as Schema from "effect/Schema";
import { ScheduledTaskSchedule, ScheduledTaskUpsertSchedule } from "./scheduledTask.ts";
const decodeSchedule = Schema.decodeUnknownSync(ScheduledTaskSchedule);
const decodeUpsertSchedule = Schema.decodeUnknownSync(ScheduledTaskUpsertSchedule);

const encodeUpsertSchedule = Schema.encodeSync(ScheduledTaskUpsertSchedule);

const decodeSchedules = Schema.decodeUnknownSync(ForwardCompatibleArray(ScheduledTaskSchedule));

it("reads and resaves zones unsupported by the client's time-zone database", () => {
  const schedule = {
    type: "fixed_time",
    timeOfDay: "04:00",
    timeZone: "Test/Unknown_City",
  } as const;
  expect(() => new Intl.DateTimeFormat("en", { timeZone: schedule.timeZone })).toThrow(RangeError);
  expect(decodeSchedules([schedule])).toEqual([schedule]);
  expect(encodeUpsertSchedule(decodeUpsertSchedule(schedule))).toEqual(schedule);
});

it("keeps zoned tasks in lists decoded with the pre-timeZone schedule shape", () => {
  const legacySchedule = Schema.Struct({
    type: Schema.Literal("fixed_time"),
    timeOfDay: Schema.String,
    weekdays: Schema.optional(Schema.Array(Schema.Int)),
  });
  expect(
    Schema.decodeUnknownSync(ForwardCompatibleArray(legacySchedule))([
      { type: "fixed_time", timeOfDay: "04:00", timeZone: "UTC" },
    ]),
  ).toEqual([{ type: "fixed_time", timeOfDay: "04:00" }]);
});

it("accepts null to clear a zone only on writes", () => {
  const schedule = { type: "fixed_time", timeOfDay: "04:00", timeZone: null };
  expect(decodeUpsertSchedule(schedule)).toEqual(schedule);
  expect(encodeUpsertSchedule(decodeUpsertSchedule(schedule))).toEqual(schedule);
  expect(() => decodeSchedule(schedule)).toThrow();
});

it.each([undefined, "UTC", "America/Toronto"])("accepts timeZone %s", (timeZone) => {
  const schedule = {
    type: "fixed_time",
    timeOfDay: "04:00",
    ...(timeZone ? { timeZone } : {}),
  };
  expect(decodeUpsertSchedule(schedule)).toEqual(schedule);
  expect(decodeSchedule(schedule)).toEqual(schedule);
});

it("rejects an empty timeZone", () => {
  expect(() =>
    decodeUpsertSchedule({ type: "fixed_time", timeOfDay: "04:00", timeZone: "" }),
  ).toThrow();
});
