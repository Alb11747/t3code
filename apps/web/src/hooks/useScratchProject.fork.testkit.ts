import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "vite-plus/test";
import { createScratchProjectActions } from "./useScratchProject";

export function runUseScratchProjectForkSuite({
  actions,
  local,
  remote,
  other,
}: {
  actions: (
    primary: EnvironmentId | null,
    localRoot: string | null,
    remoteRoot?: string | null,
    remoteConnection?: "connected" | "offline",
  ) => ReturnType<typeof createScratchProjectActions>;
  local: EnvironmentId;
  remote: EnvironmentId;
  other: EnvironmentId;
}) {
  it("prefers a remembered machine over the primary and the one on screen", () => {
    expect(actions(local, "/local/scratch").scratchEnvironmentId(other, remote)).toBe(remote);
  });

  it("falls back if the remembered machine is offline or has no scratch root", () => {
    expect(
      actions(local, "/local/scratch", "/remote/scratch", "offline").scratchEnvironmentId(
        other,
        remote,
      ),
    ).toBe(local);
    expect(actions(local, null, null).scratchEnvironmentId(other, remote)).toBe(other);
  });
}
