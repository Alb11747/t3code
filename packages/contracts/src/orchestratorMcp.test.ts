import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import {
  OrchestratorMcpScheduleTaskInput,
  OrchestratorMcpUpdateScheduledTaskInput,
} from "./orchestratorMcp.ts";

const decodeScheduleTaskInput = Schema.decodeUnknownSync(OrchestratorMcpScheduleTaskInput);
const decodeUpdateScheduledTaskInput = Schema.decodeUnknownSync(
  OrchestratorMcpUpdateScheduledTaskInput,
);

describe("orchestrator MCP contracts", () => {
  it.each([
    [false, "UTC"],
    [true, "UTC"],
    [false, null],
    [true, null],
  ])(
    "accepts timeZone in structured and JSON compatibility schedules: %s, %s",
    (asJson, timeZone) => {
      const schedule = { type: "fixed_time", timeOfDay: "04:00", timeZone };
      const encodedSchedule = asJson ? JSON.stringify(schedule) : schedule;
      expect(
        decodeScheduleTaskInput({
          title: "Dailies",
          prompt: "Claim rewards.",
          schedule: encodedSchedule,
        }).schedule,
      ).toEqual(schedule);
      expect(
        decodeUpdateScheduledTaskInput({
          scheduledTaskId: "task-zone",
          schedule: encodedSchedule,
        }).schedule,
      ).toEqual(schedule);
    },
  );

});
