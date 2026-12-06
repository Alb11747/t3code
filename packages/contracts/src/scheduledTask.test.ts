import { describe, expect, it, vi } from "vite-plus/test";
import { ForwardCompatibleArray } from "./baseSchemas.ts";
import * as Schema from "effect/Schema";

import { ScheduledTaskSchedule, ScheduledTaskUpsertSchedule } from "./scheduledTask.ts";
const decodeSchedule = Schema.decodeUnknownSync(ScheduledTaskSchedule);
const decodeUpsertSchedule = Schema.decodeUnknownSync(ScheduledTaskUpsertSchedule);

describe("ScheduledTaskSchedule", () => {
  it("accepts a one-time run only with an offset", () => {
    for (const runAt of ["2026-11-03T09:00Z", "2026-11-03T09:00:00.000-08:00"]) {
      expect(decodeUpsertSchedule({ type: "once", runAt })).toEqual({ type: "once", runAt });
    }
    for (const runAt of [
      "2026-11-03T09:00",
      "2026-13-03T09:00Z",
      "2026-02-30T09:00Z",
      "9999-12-31T23:30-01:00",
      "0000-01-01T00:00+00:01",
      "tomorrow",
    ]) {
      expect(() => decodeUpsertSchedule({ type: "once", runAt })).toThrow();
    }
  });
});

it.each(["literal", "{{body.bad", "{{unknown.field}}"])(
  "rejects invalid dedupe template %s",
  (replayKey) => {
    expect(() => decodeUpsertSchedule({ type: "webhook", dedupe: { replayKey } })).toThrow();
    expect(() =>
      decodeUpsertSchedule({ type: "webhook", dedupe: { coalesceKey: replayKey } }),
    ).toThrow();
  },
);
const encodeUpsertSchedule = Schema.encodeSync(ScheduledTaskUpsertSchedule);

const decodeSchedules = Schema.decodeUnknownSync(ForwardCompatibleArray(ScheduledTaskSchedule));

it("reads and resaves zones unsupported by the client's time-zone database", () => {
  const schedule = {
    type: "fixed_time",
    timeOfDay: "04:00",
    timeZone: "America/Coyhaique",
  } as const;
  const intl = vi.spyOn(Intl, "DateTimeFormat").mockImplementation(() => {
    throw new RangeError("Time zone unavailable on this client");
  });
  try {
    expect(decodeSchedules([schedule])).toEqual([schedule]);
    expect(encodeUpsertSchedule(decodeUpsertSchedule(schedule))).toEqual(schedule);
  } finally {
    intl.mockRestore();
  }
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
