import { expect } from "@effect/vitest";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import * as AgentUpdate from "../mcp/toolkits/environment/agentUpdate.fork.ts";
import type { ServerSelfUpdate } from "./selfUpdate.ts";

export const revokedDuringStaging = Effect.fnUntraced(function* <R, E>(
  harness: Effect.Effect<
    {
      readonly selfUpdate: ServerSelfUpdate["Service"];
      readonly order: ReadonlyArray<string>;
    },
    E,
    R
  >,
) {
  const { selfUpdate, order } = yield* harness;
  const installedVersion = "1.0.0";
  const service = yield* AgentUpdate.make({
    installedVersion,
    desktop: false,
    blocked: undefined,
    check: Effect.succeed({ installedVersion, availableVersion: "1.1.0", status: "available" }),
    prepare: () => Effect.succeed({ sent: [], skipped: [], timedOut: false }),
    updater: selfUpdate,
  });
  const denied = new OrchestratorMcpFailure({
    code: "capability_denied",
    message: "Access revoked",
  });
  const recheck = Effect.suspend(() =>
    order.includes("preflight") ? Effect.fail(denied) : Effect.void,
  );
  const result = yield* Effect.result(service.install(recheck));
  expect(order).toEqual(["download", "extract", "preflight"]);
  expect(result).toMatchObject({ failure: { code: denied.code, message: denied.message } });
  yield* service.install(Effect.void);
  expect(order).toEqual(["download", "extract", "preflight", "preflight", "accept"]);
});
