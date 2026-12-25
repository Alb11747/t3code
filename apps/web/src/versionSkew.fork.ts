import type { ServerConfig } from "@t3tools/contracts/server";
import type { ServerSelfUpdateCapability } from "@t3tools/contracts/environment";
import { leavesFork } from "@t3tools/shared/cliRelease";
import { msg } from "gt-react";

import { mSource as m } from "gt-react";
import { type MessageResolver } from "./i18n/messages";

import { resolveServerSelfUpdateCapability, serverUpdateTargetVersion } from "./versionSkew";

type Refusal = "unknown-version" | "leaves-fork" | "changed";

export type RequestedServerUpdate =
  | { readonly targetVersion: string }
  | { readonly refusal: Refusal };

/**
 * Checked just before a request is sent, because an older fork host accepts any target. Without a
 * known version a service host could be fork or upstream, so nothing is sent. Desktop-managed hosts
 * install from their own app's feed.
 */
export function requestedServerUpdate(
  version: string,
  capability: ServerSelfUpdateCapability | null | undefined,
  serverVersion: string | undefined,
): RequestedServerUpdate {
  const targetVersion = serverUpdateTargetVersion(version, capability, serverVersion);
  if (capability === "desktop-managed") return { targetVersion };
  if (serverVersion === undefined) return { refusal: "unknown-version" };
  return leavesFork(serverVersion, targetVersion) ? { refusal: "leaves-fork" } : { targetVersion };
}

/**
 * Re-reads the host as it is when the request goes out: a host that reconnected as something else,
 * such as an older fork service where a desktop app was, is not sent the planned target.
 */
export function plannedServerUpdate(
  planned: {
    readonly selfUpdate: ServerSelfUpdateCapability | null;
    readonly targetVersion: string;
    readonly channel?: string | undefined;
    readonly targetDatabaseMigration?: number | undefined;
  },
  config: Pick<ServerConfig, "environment"> | null | undefined,
): RequestedServerUpdate {
  if (config === null || config === undefined) return { refusal: "unknown-version" };
  const selfUpdate = resolveServerSelfUpdateCapability(config);
  if (selfUpdate !== planned.selfUpdate) return { refusal: "changed" };
  if (
    planned.channel !== undefined &&
    leavesFork(config.environment.serverVersion, planned.targetVersion)
  ) {
    return { refusal: "leaves-fork" };
  }
  const request = requestedServerUpdate(
    planned.targetVersion,
    selfUpdate,
    config.environment.serverVersion,
  );
  // A migration check belongs to the exact release, never its upstream base.
  if (
    planned.targetDatabaseMigration !== undefined &&
    "targetVersion" in request &&
    request.targetVersion !== planned.targetVersion
  )
    return { refusal: "changed" };
  return request;
}

export function requestedServerUpdateRefusal(
  refusal: Refusal,
  version: string,
  resolve: MessageResolver = m,
): string {
  return refusal === "unknown-version"
    ? resolve(msg("Reconnect to this server so its version is known, then update it."))
    : refusal === "changed"
      ? resolve(msg("This server changed since the update was offered. Check it and try again."))
      : resolve(
          msg`This server runs a fork build and ${{ version }} is an upstream build. Install upstream separately.`,
        );
}
