import { expect, it } from "vite-plus/test";

import { messagingAge } from "./messagingTime.fork.ts";

it.each([
  [-500, 0, "s"],
  [999, 0, "s"],
  [59_999, 59, "s"],
  [60_000, 1, "min"],
  [3_599_999, 59, "min"],
  [3_600_000, 1, "h"],
  [86_399_999, 23, "h"],
  [86_400_000, 1, "d"],
] as const)("rounds %i ms down to %i %s", (difference, value, unit) => {
  const deliveredAt = 171_000_000;
  expect(messagingAge(deliveredAt - difference, deliveredAt)).toEqual({ value, unit });
});
