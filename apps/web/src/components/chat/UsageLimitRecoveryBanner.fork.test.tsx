import { RunId } from "@t3tools/contracts/baseSchemas";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vite-plus/test";

import { useUsageLimitRecoveryBannerItem } from "./UsageLimitRecoveryBanner";

vi.mock("gt-react", async (importOriginal) => ({
  ...(await importOriginal<typeof import("gt-react")>()),
  useGT: () => (text: string) => text,
}));

const stoppedAt = new Date(2026, 9, 20, 12, 0);

function RecoveryBanner(props: NonNullable<Parameters<typeof useUsageLimitRecoveryBannerItem>[0]>) {
  const item = useUsageLimitRecoveryBannerItem(props);
  return (
    <>
      {item?.description}
      {item?.actions}
    </>
  );
}

describe("useUsageLimitRecoveryBannerItem", () => {
  it("uses the current failure's deadline for recovery actions", () => {
    using _now = vi.spyOn(Date, "now").mockReturnValue(new Date(2026, 9, 20, 16).getTime());
    const props = {
      runId: RunId.make("run-2"),
      errorCode: null,
      resetAt: new Date(2026, 9, 20, 17).toISOString(),
      stoppedAt: stoppedAt.toISOString(),
      isRetry: false,
      settled: false,
      requestPending: false,
      snoozedUntil: null,
      recovery: {
        runId: RunId.make("run-1"),
        resetAt: new Date(2026, 9, 20, 14).toISOString(),
        nextCheckAt: new Date(2026, 9, 20, 15).toISOString(),
        autoResume: false,
      },
      timestampFormat: "24-hour" as const,
      onChange: async () => {},
    };
    const markup = renderToStaticMarkup(<RecoveryBanner {...props} />);
    expect(markup).toContain("Resets 17:00");
    expect(markup).toContain("Resume at reset");
    expect(markup).not.toMatch(/<button[^>]*\bdisabled=/);
  });
});
