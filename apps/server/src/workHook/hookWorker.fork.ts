import * as NodeWorkerThreads from "node:worker_threads";
import * as Effect from "effect/Effect";

import { rawAsset } from "../rawAsset.ts";

const HOOK_TIMEOUT_MS = 2_000;

export type HookReply = { readonly answer: unknown } | { readonly problem: string };

interface Loaded {
  readonly version: string;
  readonly worker: NodeWorkerThreads.Worker;
  readonly waiting: Map<number, (reply: HookReply) => void>;
}

/** One worker that keeps one version of the hook file loaded. */
export const makeHookWorker = () => {
  let current: Loaded | undefined;
  let nextId = 0;

  // Nothing waits for the thread to end: a native call can hold it for long.
  const stop = (loaded: Loaded, problem: string) => {
    if (current === loaded) current = undefined;
    const waiting = [...loaded.waiting.values()];
    loaded.waiting.clear();
    for (const reply of waiting) reply({ problem });
    void loaded.worker.terminate();
  };

  /** Starts loading the file unless this version is loaded. */
  const load = (path: string, version: string): Loaded => {
    if (current?.version === version) return current;
    if (current) stop(current, "The file changed during the call.");
    const worker = new NodeWorkerThreads.Worker(rawAsset("workHook/hook.fork.raw.cjs"), {
      eval: true,
      workerData: path,
    });
    const loaded: Loaded = { version, worker, waiting: new Map() };
    worker.on("message", ({ id, ...reply }: HookReply & { readonly id: number }) => {
      const waiting = loaded.waiting.get(id);
      loaded.waiting.delete(id);
      waiting?.(reply as HookReply);
    });
    worker.on("error", (error) => stop(loaded, error.message));
    worker.on("exit", () => stop(loaded, "It ended its own thread."));
    worker.unref();
    current = loaded;
    return loaded;
  };

  const call = (path: string, version: string, input: unknown): Effect.Effect<HookReply> =>
    Effect.suspend(() => {
      const loaded = load(path, version);
      return Effect.callback<HookReply>((resume) => {
        const id = nextId++;
        loaded.waiting.set(id, (reply) => resume(Effect.succeed(reply)));
        // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
        loaded.worker.postMessage({ id, input });
        return Effect.sync(() => loaded.waiting.delete(id));
      }).pipe(
        Effect.timeoutOrElse({
          duration: HOOK_TIMEOUT_MS,
          orElse: () =>
            Effect.sync((): HookReply => {
              const problem = `It did not answer within ${HOOK_TIMEOUT_MS / 1000} seconds.`;
              stop(loaded, problem);
              return { problem };
            }),
        }),
      );
    });

  const close = () => {
    if (current) stop(current, "The server is stopping.");
  };

  return { call, close };
};
