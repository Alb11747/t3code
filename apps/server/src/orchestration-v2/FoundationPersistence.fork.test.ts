import type * as NodeWorkerThreads from "node:worker_threads";
import { vi } from "vite-plus/test";
import { runFoundationPersistenceForkSuite } from "./FoundationPersistence.fork.testkit.ts";

// Upstream removed FoundationPersistence.test.ts, which hosted this suite; the prune pass is
// proven by counting the SQL statements the SQLite worker receives.
const workerStatements = vi.hoisted((): Array<{ readonly sql: string }> => []);

vi.mock("node:worker_threads", async (importOriginal) => {
  const actual = await importOriginal<typeof NodeWorkerThreads>();
  class RecordedWorker extends actual.Worker {
    override postMessage(...args: Parameters<NodeWorkerThreads.Worker["postMessage"]>) {
      const [message] = args;
      if (typeof message === "object" && message !== null && typeof message.sql === "string") {
        workerStatements.push({ sql: message.sql });
      }
      return super.postMessage(...args);
    }
  }
  return { ...actual, Worker: RecordedWorker };
});

runFoundationPersistenceForkSuite({ workerStatements });
