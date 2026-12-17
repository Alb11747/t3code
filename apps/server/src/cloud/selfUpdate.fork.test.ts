import { describe, expect, it } from "vite-plus/test";

import { forkLineageRefusal } from "./selfUpdate.fork.ts";

// On Dec 17, 2026 a fork service host accepted upstream npm's newer nightly from a fork desktop.
describe("forkLineageRefusal", () => {
  const fork = "0.1.17-nightly.20261214.6183.fork.1";

  it("refuses implicit moves from a fork host to an upstream build", () => {
    expect(forkLineageRefusal(fork, "0.1.17-nightly.20261217.6360")).toContain(
      "is an upstream build",
    );
    expect(forkLineageRefusal(fork, "0.1.17-preview.20261217.6360")).not.toBeNull();
  });

  it("allows fork targets, upstream hosts and the Stable track switch", () => {
    expect(forkLineageRefusal(fork, "0.1.17-nightly.20261217.6360.fork")).toBeNull();
    expect(
      forkLineageRefusal("0.1.17-nightly.20261214.6183", "0.1.17-nightly.20261217.6360"),
    ).toBeNull();
    // The crossing still has to pass trackSwitchBlockReason's database check.
    expect(forkLineageRefusal(fork, "0.1.18")).toBeNull();
  });
});
