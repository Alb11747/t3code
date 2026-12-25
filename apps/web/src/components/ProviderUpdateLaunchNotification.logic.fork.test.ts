import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { mSource } from "gt-react";
import { expect, it } from "vite-plus/test";

import {
  getProviderUpdateRunOutcome,
  getProviderUpdateRunToastView,
} from "@t3tools/client-runtime/provider-update-all";
import { getProviderUpdateSidebarPillView } from "./ProviderUpdateLaunchNotification.logic";
import {
  collectUpdateEverythingResult,
  machineProviderFailure,
} from "./sidebar/updateEverything.logic";

const codex: ServerProvider = {
  instanceId: ProviderInstanceId.make("codex"),
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: "1.0.0",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-12-24T07:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
  updateState: {
    status: "queued",
    startedAt: null,
    finishedAt: null,
    message: "Waiting for Codex to finish its work.",
    output: null,
  },
};

it("an update that waits for the provider is neither a failure nor in progress", () => {
  const run = {
    environmentId: EnvironmentId.make("pc"),
    machineLabel: "PC",
    driver: codex.driver,
    instanceId: codex.instanceId,
    result: AsyncResult.success({ providers: [codex] }),
  };
  const outcome = getProviderUpdateRunOutcome(run);
  const line = "PC · Codex: Waiting for Codex to finish its work.";
  expect(outcome).toEqual({ status: "waiting", line });
  // "Update everything" can restart the server and so end the wait, so it must name it.
  expect(machineProviderFailure([outcome])).toBe(line);
  expect(
    collectUpdateEverythingResult(
      { localVersion: null, localFailures: [], servers: [], providers: [outcome] },
      mSource,
    ).failures,
  ).toEqual([line]);
  expect(getProviderUpdateRunToastView([run])).toBeNull();
  expect(getProviderUpdateSidebarPillView([codex])).toBeNull();
});
