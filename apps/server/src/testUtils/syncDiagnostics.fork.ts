// oxlint-disable-next-line effecttsgo/node-builtin-import -- the unref-ed heartbeat must work even when the test clock is frozen.
import * as NodeTimers from "node:timers";
import * as NodeDiagnosticsChannel from "node:diagnostics_channel";
import * as NodeNet from "node:net";
import { afterAll, beforeEach } from "vite-plus/test";

// These diagnostics run only in fork sync checks. Keep request data, paths
// outside the project and environment values out of the logs.
function reportSyncState(phase: string) {
  if (process.env.T3_SYNC_DIAGNOSTICS !== "1") return;
  const resources = new Map<string, number>();
  for (const name of process.getActiveResourcesInfo()) {
    resources.set(name, (resources.get(name) ?? 0) + 1);
  }
  process.stderr.write(JSON.stringify({ phase, resources: Object.fromEntries(resources) }) + "\n");
}

if (process.env.T3_SYNC_DIAGNOSTICS === "1") {
  // The enclosing test layer owns the socket beyond the peer route scope.
  const listening = NodeDiagnosticsChannel.channel("tracing:net.server.listen:asyncEnd");
  const opened = (event: unknown) => {
    if (!event || typeof event !== "object" || !("server" in event)) return;
    const server = event.server;
    if (!(server instanceof NodeNet.Server) || !server.listening) return;
    const address = server.address();
    if (!address || typeof address === "string") return;
    const port = address.port;
    reportSyncState("listener open " + port);
    server.once("close", () => reportSyncState("listener closed " + port));
  };
  listening.subscribe(opened);
  afterAll(() => {
    listening.unsubscribe(opened);
  });
  beforeEach(({ task }) => {
    const name = task.file?.name + " " + task.id;
    reportSyncState("start " + name);
    // oxlint-disable-next-line effecttsgo/global-timers -- use real time outside the scheduler under test.
    const timer = NodeTimers.setInterval(() => reportSyncState("waiting " + name), 30_000);
    timer.unref();
    return () => {
      NodeTimers.clearInterval(timer);
      reportSyncState("finish " + name);
    };
  });
}
