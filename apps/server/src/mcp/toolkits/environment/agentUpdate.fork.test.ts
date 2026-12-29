import { expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_PREPARE_RESTART_BUDGET_MS } from "@t3tools/contracts/prepareRestart.fork";
import { ServerSelfUpdateError } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Toolkit from "effect/ai/Toolkit";
import * as TestClock from "effect/testing/TestClock";

import {
  SessionCredentialVerificationError,
  SessionTokenExpiredError,
  SessionTokenRevokedError,
  UnknownSessionTokenError,
} from "../../../auth/SessionStore.ts";
import { PrepareRestartError } from "../../../orchestration-v2/PrepareRestart.fork.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { liveThreadsLayer } from "../../McpToolAccess.testkit.ts";
import { desktopStatus, handler, make } from "./agentUpdate.fork.ts";
import { AgentUpdate, UpdateTool, refused } from "./updateTool.fork.ts";

const tools = Toolkit.make(UpdateTool);
const handlers = McpToolAccess.HandlersLayer.layer(
  McpToolAccess.toLayer(tools, { t3_update: handler }),
);
const installedVersion = "1.2.3";
const availableVersion = "1.2.4";
const status = { installedVersion, availableVersion, status: "available" };

it.effect("only install needs full access and neither action can cross a link", () =>
  Effect.gen(function* () {
    const toolkit = yield* tools;
    const call = (
      action: "check" | "install",
      access: "approval-required" | "full-access",
      linked = false,
      target?: EnvironmentId,
    ) =>
      toolkit
        .handle("t3_update", target === undefined ? { action } : { action, environmentId: target })
        .pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.map((results) => results.at(-1)?.result),
          Effect.provideService(McpInvocationContext, {
            environmentId: EnvironmentId.make("local"),
            requestNamespace: "client:session",
            thread: undefined,
            client: { sessionId: "session", label: "Test", access, linked },
            capabilities: new Set(["orchestration" as const]),
            issuedAt: 0,
          }),
        );
    expect(yield* call("check", "approval-required")).toEqual(status);
    expect(yield* call("install", "approval-required")).toMatchObject({
      code: "capability_denied",
    });
    expect(yield* call("install", "full-access")).toMatchObject({ status: "installed" });
    for (const action of ["check", "install"] as const) {
      expect(yield* call(action, "full-access", true)).toMatchObject({
        message: expect.stringContaining("Ask a thread"),
      });
      expect(yield* call(action, "full-access", false, EnvironmentId.make("other"))).toMatchObject({
        message: expect.stringContaining("Ask a thread"),
      });
    }
  }).pipe(
    Effect.provide(Layer.merge(handlers, liveThreadsLayer)),
    Effect.provideService(AgentUpdate, {
      check: Effect.succeed(status),
      verifyActive: () => Effect.void,
      install: (recheck) => Effect.as(recheck, { ...status, status: "installed" }),
    }),
  ),
);

const options = {
  installedVersion,
  desktop: false,
  blocked: undefined,
  check: Effect.succeed(status),
  prepare: () => Effect.die("Unexpected preparation"),
  updater: {
    update: () => Effect.die("Unexpected update"),
    commitDesktopUpdate: () => Effect.die("Unexpected commit"),
  },
};

it.effect("reports the last desktop check and unsupported servers without preparation", () =>
  Effect.gen(function* () {
    const check = desktopStatus(installedVersion, {
      currentVersion: installedVersion,
      checkedAt: "2026-12-01T00:00:00Z",
      enabled: true,
      status: "up-to-date",
      downloadedVersion: null,
      availableVersion: null,
      message: null,
    });
    const desktop = yield* make({ ...options, desktop: true, check: Effect.succeed(check) });
    expect(yield* desktop.check).toEqual({
      installedVersion,
      availableVersion: null,
      status: "up-to-date",
      checkedAt: "2026-12-01T00:00:00Z",
    });
    const unsupported = yield* make({
      ...options,
      blocked: "Cannot update",
      check: Effect.die("Unexpected lookup"),
    });
    expect(yield* unsupported.check).toEqual({
      installedVersion,
      availableVersion: null,
      status: "Cannot update",
    });
    expect((yield* Effect.flip(unsupported.install(Effect.void))).message).toBe("Cannot update");
  }),
);

it.effect("times out restart preparation and excludes concurrent installs", () =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const service = yield* make({
      ...options,
      prepare: () => Deferred.succeed(started, undefined).pipe(Effect.andThen(Effect.never)),
      updater: {
        ...options.updater,
        update: ({ targetVersion }) => Effect.succeed({ method: "boot-service", targetVersion }),
      },
    });
    const first = yield* service.install(Effect.void).pipe(Effect.forkChild);
    yield* Deferred.await(started);
    expect((yield* Effect.flip(service.install(Effect.void))).message).toContain(
      "already in progress",
    );
    yield* TestClock.adjust(DEFAULT_PREPARE_RESTART_BUDGET_MS);
    expect((yield* Fiber.join(first)).availableVersion).toBe(availableVersion);
  }),
);

it.effect("refuses an upstream desktop handoff on a fork and rechecks access after download", () =>
  Effect.gen(function* () {
    const fork = "1.2.3-nightly.20261201.1.fork.1";
    const service = yield* make({
      ...options,
      desktop: true,
      installedVersion: fork,
      prepare: () => Effect.succeed({ sent: [], skipped: [], timedOut: false }),
      updater: {
        ...options.updater,
        update: () =>
          Effect.succeed({
            method: "desktop-app",
            targetVersion: availableVersion,
            desktopUpdateToken: "prepared",
          }),
      },
    });
    for (const desktop of [false, true]) {
      const report = yield* make({
        ...options,
        desktop,
        installedVersion: fork,
        check: Effect.succeed({ ...status, installedVersion: fork }),
      });
      expect(yield* report.check).toMatchObject({
        availableVersion: null,
        status: expect.stringContaining("upstream build"),
      });
      if (!desktop)
        expect((yield* Effect.flip(report.install(Effect.void))).message).toContain(
          "upstream build",
        );
    }
    expect((yield* Effect.flip(service.install(Effect.void))).message).toContain("upstream build");
    let allowed = true;
    const revoked = yield* make({
      ...options,
      desktop: true,
      prepare: () =>
        Effect.fail(
          new PrepareRestartError({ stage: "list_candidates", cause: new Error("offline") }),
        ),
      updater: {
        ...options.updater,
        update: () =>
          Effect.sync(() => {
            allowed = false;
            return {
              method: "desktop-app" as const,
              targetVersion: availableVersion,
              desktopUpdateToken: "prepared",
            };
          }),
      },
    });
    const recheck = Effect.suspend(() => (allowed ? Effect.void : Effect.fail(refused("revoked"))));
    expect((yield* Effect.flip(revoked.install(recheck))).message).toBe("revoked");
  }),
);

it.effect.each([false, true])(
  "checks outside sessions through activation (desktop=%s)",
  (desktop) =>
    Effect.gen(function* () {
      const toolkit = yield* tools;
      for (const failure of ["missing", "revoked", "expired", "lookup", "none"] as const) {
        const events: string[] = [];
        const now = yield* DateTime.now;
        const service = yield* make({
          ...options,
          desktop,
          prepare: () => Effect.succeed({ sent: [], skipped: [], timedOut: false }),
          updater: {
            update: Effect.fnUntraced(function* ({ targetVersion }, progress) {
              events.push("stage");
              if (desktop)
                return {
                  method: "desktop-app" as const,
                  targetVersion,
                  desktopUpdateToken: "prepared",
                };
              if (progress) yield* progress("installing");
              events.push("activate");
              return { method: "boot-service" as const, targetVersion };
            }),
            commitDesktopUpdate: () => {
              events.push("activate");
              return Effect.fail(new ServerSelfUpdateError({ reason: "test handoff" }));
            },
          },
        });
        const results = yield* toolkit.handle("t3_update", { action: "install" }).pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.provideService(McpInvocationContext, {
            environmentId: EnvironmentId.make("local"),
            requestNamespace: "client:outside",
            thread: undefined,
            client: { sessionId: "outside", label: "Test", access: "full-access" },
            capabilities: new Set(["orchestration" as const]),
            issuedAt: 0,
          }),
          Effect.provideService(AgentUpdate, {
            ...service,
            verifyActive: (sessionId) =>
              Effect.gen(function* () {
                expect(sessionId).toBe("outside");
                if (failure === "missing")
                  return yield* new UnknownSessionTokenError({ sessionId });
                if (!events.includes("stage") || failure === "none") return;
                if (failure === "revoked")
                  return yield* new SessionTokenRevokedError({ sessionId, revokedAt: now });
                if (failure === "expired")
                  return yield* new SessionTokenExpiredError({
                    sessionId,
                    expiresAt: now,
                    observedAt: now,
                  });
                return yield* new SessionCredentialVerificationError({
                  sessionId,
                  cause: new Error("offline"),
                });
              }),
          }),
        );
        expect(events, failure).toEqual(
          failure === "none" ? ["stage", "activate"] : failure === "missing" ? [] : ["stage"],
        );
        if (failure !== "none")
          expect(results.at(-1)?.result).toMatchObject({ code: "capability_denied" });
      }
    }).pipe(Effect.provide(Layer.merge(handlers, liveThreadsLayer))),
);
