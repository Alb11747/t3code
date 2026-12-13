import { describe, expect, it } from "vite-plus/test";
import {
  getDesktopUpdateReleaseHistoryUrl,
  getDesktopUpdateReleaseUrl,
} from "./desktopUpdate.logic";

describe("desktop update UI helpers", () => {
  it.each([
    "owner/repo/extra",
    "owner#notes/repo",
    "owner/repo#notes",
    "owner?tab=notes/repo",
    "owner/repo?tab=notes",
  ])("falls back to upstream for an invalid configured repository: %s", (repository) => {
    expect(getDesktopUpdateReleaseHistoryUrl(repository)).toBe(
      "https://github.com/pingdotgg/t3code/releases",
    );
    expect(getDesktopUpdateReleaseUrl("1.2.3", repository)).toBe(
      "https://github.com/pingdotgg/t3code/releases/tag/v1.2.3",
    );
  });

  it.each(["fork", "fork.1"])(
    "uses the updater's repository for %s release and history links",
    (suffix) => {
      const historyUrl = "https://github.com/Alb11747/t3code/releases";
      const version = `0.0.46-nightly.20261010.14.${suffix}`;
      expect(getDesktopUpdateReleaseUrl(version, "pingdotgg/t3code", historyUrl)).toBe(
        `${historyUrl}/tag/v${version}`,
      );
      expect(getDesktopUpdateReleaseHistoryUrl(undefined, historyUrl)).toBe(historyUrl);
    },
  );
});
