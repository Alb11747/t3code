import { expect, it } from "vite-plus/test";

import { resolveNitroComposerDelivery } from "./composerDelivery.ts";

it("keeps ordinary sends pending through compaction when steering is unavailable", () => {
  const input = {
    running: true,
    canSteer: false,
    deferSteerForCompaction: true,
    followUpBehavior: "steer" as const,
  };
  expect(resolveNitroComposerDelivery(input)).toBe("auto");
  expect(resolveNitroComposerDelivery({ ...input, followUp: "queue" })).toBe("queue");
  expect(resolveNitroComposerDelivery({ ...input, followUp: "steer" })).toBe("steer");
  expect(resolveNitroComposerDelivery({ ...input, deferSteerForCompaction: false })).toBe("queue");
  expect(resolveNitroComposerDelivery({ ...input, canSteer: true })).toBe("steer");
});
