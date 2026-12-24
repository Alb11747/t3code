/**
 * Fork diagnostic, off by default. `T3CODE_STALL_STACKS=1` turns it on; remove the variable and
 * restart to turn it off. Remove this file and its hook in EventLoopMonitor.ts once the freezes in
 * https://github.com/Alb11747/t3code/issues/280 are explained (failed alternatives are there too).
 */
import * as NodeInspector from "node:inspector";
import * as NodePerfHooks from "node:perf_hooks";

import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";

const SAMPLE_MS = 200;
const BEAT_MS = 1000;
const MIN_STALL_MS = 2000;
const MAX_STACKS = 3;
const MAX_FRAMES = 40;

class StallSamplerError extends Schema.TaggedError<StallSamplerError>()("StallSamplerError", {
  cause: Schema.Defect(),
}) {}

const attempt = <A>(run: () => A) =>
  Effect.try({ try: run, catch: (cause) => new StallSamplerError({ cause }) });

export interface StallStack {
  /** About how long the stall spent in this stack. */
  readonly ms: number;
  /** `function file:line`, innermost first. The line is where the function is defined. */
  readonly frames: ReadonlyArray<string>;
}

// Only file and Node module names: a data: or eval URL can hold source text, and a longer path can
// hold a user name.
const describeFrame = ({ functionName, url, lineNumber }: NodeInspector.Runtime.CallFrame) => {
  const file = /^(?:file:|node:|\/|[a-z]:\\)/i.test(url)
    ? url
        .replace(/[?#].*$/, "")
        .split(/[\\/]/)
        .slice(-2)
        .join("/")
    : "";
  return `${functionName || "(anonymous)"}${file && ` ${file}:${lineNumber + 1}`}`;
};

const mainStacks = (
  { nodes, samples = [], timeDeltas = [], startTime, endTime }: NodeInspector.Profiler.Profile,
  stall: { readonly startedMsAgo: number; readonly endedMsAgo: number },
): ReadonlyArray<StallStack> => {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const parentOf = new Map(
    nodes.flatMap((node) => (node.children ?? []).map((child) => [child, node.id] as const)),
  );
  // Time, not sample counts: V8 adds samples while hot code runs, but not during a system call.
  const msByLeaf = new Map<number, number>();
  let at = startTime;
  samples.forEach((id, index) => {
    at += timeDeltas[index] ?? 0;
    // Every recording begins with a sample of the code that started it.
    if (index === 0) return;
    const msAgo = (endTime - at) / 1000;
    if (msAgo > stall.startedMsAgo || msAgo < stall.endedMsAgo) return;
    if (byId.get(id)?.callFrame.functionName === "(idle)") return;
    const ms = (timeDeltas[index + 1] ?? endTime - at) / 1000;
    msByLeaf.set(id, (msByLeaf.get(id) ?? 0) + ms);
  });
  return [...msByLeaf]
    .sort((left, right) => right[1] - left[1])
    .slice(0, MAX_STACKS)
    .map(([leaf, ms]) => {
      const frames: string[] = [];
      for (
        let node = byId.get(leaf);
        node !== undefined && frames.length < MAX_FRAMES;
        node = byId.get(parentOf.get(node.id) ?? -1)
      ) {
        if (node.callFrame.functionName !== "(root)") frames.push(describeFrame(node.callFrame));
      }
      return { ms: Math.round(ms), frames };
    });
};

/**
 * Starts the sampler for the scope and returns an effect that takes the main stacks of the longest
 * stall since its last run. It never fails: a broken sampler logs once and stays off.
 */
export const start = Effect.fn("EventLoopStallStack.start")(function* (options?: {
  readonly minStallMs: number;
  readonly sampleMs: number;
}) {
  const { minStallMs = MIN_STALL_MS, sampleMs = SAMPLE_MS } = options ?? {};
  const session = new NodeInspector.Session();
  let failure: Error | undefined;
  let running = false;
  const finished: NodeInspector.Profiler.Profile[] = [];
  let recording = 0;
  let previousBeat = 0;
  let stall = { startedAt: 0, endedAt: 0 };

  const post = (method: string, params?: object) =>
    session.post(method, params, (error) => {
      failure ??= error ?? undefined;
    });
  const stop = () => {
    running = false;
    try {
      session.disconnect();
    } catch {
      // The sampler is a diagnostic; the server must not notice that it broke.
    }
  };
  const beat = () => {
    const now = NodePerfHooks.performance.now();
    if (now - previousBeat > stall.endedAt - stall.startedAt) {
      stall = { startedAt: previousBeat, endedAt: now };
    }
    previousBeat = now;
    return now;
  };
  const switchRecording = () => {
    // The next recording starts first. With none running V8 drops its code map, and building it
    // again blocks a large server for a second or more.
    NodeInspector.console.profile(`stall-${recording + 1}`);
    NodeInspector.console.profileEnd(`stall-${recording}`);
    recording += 1;
    const profile = finished.pop();
    if (profile === undefined) throw new Error("V8 returned no recording");
    return profile;
  };
  const giveUp = (error: StallSamplerError) => {
    stop();
    return Effect.logWarning("event loop stall stacks unavailable", { cause: error.cause }).pipe(
      Effect.as(undefined),
    );
  };

  const startedAt = NodePerfHooks.performance.now();
  yield* Effect.addFinalizer(() => Effect.sync(stop));
  const started = yield* attempt(() => {
    session.connect();
    session.on("Profiler.consoleProfileFinished", ({ params }) => {
      finished.push(params.profile);
    });
    post("Profiler.enable");
    post("Profiler.setSamplingInterval", { interval: sampleMs * 1000 });
    if (failure !== undefined) throw failure;
    NodeInspector.console.profile("stall-0");
    // Proves that recordings arrive.
    switchRecording();
    running = true;
    return true;
  }).pipe(Effect.catch(giveUp));
  if (started === undefined) return Effect.undefined;

  previousBeat = NodePerfHooks.performance.now();
  yield* Effect.logInfo("event loop stall stacks on", {
    startMs: Math.round(previousBeat - startedAt),
  });
  yield* Effect.sync(beat).pipe(
    Effect.repeat(Schedule.spaced(`${Math.min(BEAT_MS, minStallMs / 2)} millis`)),
    Effect.forkScoped,
  );
  return Effect.suspend(() => {
    if (!running) return Effect.undefined;
    const now = beat();
    const { startedAt, endedAt } = stall;
    stall = { startedAt: now, endedAt: now };
    return attempt(() => {
      const profile = switchRecording();
      if (endedAt - startedAt < minStallMs) return undefined;
      return mainStacks(profile, { startedMsAgo: now - startedAt, endedMsAgo: now - endedAt });
    }).pipe(Effect.catch(giveUp));
  });
});

/** Adds the stacks to a sampler's readings when `T3CODE_STALL_STACKS` is on. */
export const withStallStacks = Effect.fn("EventLoopStallStack.withStallStacks")(function* <
  A extends object,
  E,
  R,
>(makeSampler: Effect.Effect<Effect.Effect<A>, E, R>) {
  const enabled = yield* Config.Boolean("T3CODE_STALL_STACKS").pipe(
    Config.withDefault(false),
    Effect.orElseSucceed(() => false),
  );
  const takeStacks = enabled ? yield* start() : undefined;
  const sample = yield* makeSampler;
  if (takeStacks === undefined) return sample;
  return Effect.zipWith(sample, takeStacks, (readings, stacks) => ({ ...readings, stacks }));
});
