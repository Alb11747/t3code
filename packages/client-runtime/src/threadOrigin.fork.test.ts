import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import { resolveThreadOrigin } from "./threadOrigin.ts";

const here = EnvironmentId.make("environment-here");
const linked = EnvironmentId.make("environment-linked");
const launcher = ThreadId.make("thread-launcher");
const owner = ThreadId.make("thread-owner");

const launched = {
  lineage: {
    parentThreadId: null,
    relationshipToParent: null,
    rootThreadId: ThreadId.make("thread-self"),
  },
  forkedFrom: null,
  launchedFrom: { threadId: launcher, title: "Launcher" },
};

describe("resolveThreadOrigin for a launched thread", () => {
  it("leads to its owner, without the launcher's title", () => {
    expect(resolveThreadOrigin({ ...launched, reportTo: { threadId: owner } }, here)).toEqual({
      kind: "reports-to",
      ref: { environmentId: here, threadId: owner },
      title: null,
    });
  });

  it("leads to an owner on a linked machine, even one with the launcher's thread id", () => {
    expect(
      resolveThreadOrigin(
        { ...launched, reportTo: { threadId: launcher, environmentId: linked } },
        here,
      ),
    ).toEqual({
      kind: "reports-to",
      ref: { environmentId: linked, threadId: launcher },
      title: null,
    });
  });

  it("keeps the recorded title when the launcher is the owner", () => {
    expect(
      resolveThreadOrigin({ ...launched, reportTo: { threadId: launcher } }, here),
    ).toMatchObject({ kind: "reports-to", title: "Launcher" });
  });

  it("leads to the launcher without an owner", () => {
    expect(resolveThreadOrigin({ ...launched, reportTo: null }, here)).toEqual({
      kind: "launched",
      ref: { environmentId: here, threadId: launcher },
      title: "Launcher",
    });
  });

  it("keeps a subagent's parent over its owner", () => {
    expect(
      resolveThreadOrigin(
        {
          ...launched,
          lineage: {
            ...launched.lineage,
            parentThreadId: launcher,
            relationshipToParent: "subagent",
          },
          reportTo: { threadId: owner },
        },
        here,
      ),
    ).toMatchObject({ kind: "subagent", ref: { threadId: launcher } });
  });
});
