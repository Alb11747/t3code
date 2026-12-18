import { describe, it } from "@effect/vitest";

import * as Story from "../testkit/story/Story.ts";

const { HttpAuth } = Story;
const { CURRENT_ORIGIN, PREVIOUS_ORIGIN, THREAD_HISTORY } = HttpAuth;

const historyStory = (name: string) => {
  const host = HttpAuth.host(`env-http-${name}`, {
    httpBaseUrl: CURRENT_ORIGIN,
    aliasOrigins: [PREVIOUS_ORIGIN],
    dpopEnabled: true,
  });
  const run = Story.make({
    name,
    initialCloudAccount: { accountId: "account-1" },
    hosts: [host],
  });
  return { host, run };
};

// Fork: an older history page waits at least 30 seconds (upstream now allows 60), then fails with
// no retry (threadHistoryHttp.ts).
describe("Fork: Thread History Page Timeout", () => {
  it.effect("loads an older thread history page that answers after 29 seconds", () => {
    const { host, run } = historyStory("history-page-29-seconds");
    return run(
      Story.Relay.linkHost(host, { httpBaseUrl: CURRENT_ORIGIN }),
      HttpAuth.respond(host, "thread-history", { kind: "gate-then-ok" }),
      HttpAuth.startFetch("slow-history", host, "thread-history"),
      HttpAuth.awaitRequest(host, "thread-history"),
      Story.advance("29 seconds"),
      HttpAuth.releaseGate(host, "thread-history"),
      HttpAuth.awaitPending("slow-history"),
      HttpAuth.expectSuccess(THREAD_HISTORY),
      HttpAuth.expectLastCall({ requestCount: 1, abortedFlags: [false] }),
      Story.settle(10),
    );
  });

  it.effect("fails an older thread history page at its deadline without retrying", () => {
    const { host, run } = historyStory("history-page-deadline");
    return run(
      Story.Relay.linkHost(host, { httpBaseUrl: CURRENT_ORIGIN }),
      HttpAuth.respond(host, "thread-history", { kind: "gate-then-ok" }),
      HttpAuth.startFetch("stalled-history", host, "thread-history"),
      HttpAuth.awaitRequest(host, "thread-history"),
      Story.advance("60 seconds"),
      HttpAuth.awaitPending("stalled-history"),
      HttpAuth.expectFailure({ _tag: "RemoteEnvironmentAuthTimeoutError", timeoutMs: 60_000 }),
      HttpAuth.expectLastCall({ requestCount: 1 }),
      Story.settle(10),
    );
  });
});
