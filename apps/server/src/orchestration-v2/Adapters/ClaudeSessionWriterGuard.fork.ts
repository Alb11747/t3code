import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { isProcessAlive } from "../../serverRuntimeState.ts";

// Claude Code takes no lock on a conversation, so a second process resuming one forks it (Dec 9,
// 2026: a dev server on a copied database resumed five live sessions). Each running claude lists
// itself in `<claude home>/sessions/<pid>.json` (same shape 2.1.316 to 2.1.346); resume checks it.

/** Pids of the CLIs this server spawned and that have not exited; never another server's. */
export const ownClaudePids = new Set<number>();

/** Records a spawned CLI (its pid may arrive on "spawn") until it exits. */
export const trackOwnClaudeProcess = (child: {
  readonly pid?: number | undefined;
  once(event: "spawn" | "exit", listener: () => void): unknown;
}) => {
  const track = (pid: number) => {
    ownClaudePids.add(pid);
    child.once("exit", () => ownClaudePids.delete(pid));
  };
  if (child.pid !== undefined) track(child.pid);
  else child.once("spawn", () => child.pid !== undefined && track(child.pid));
};

const RESUME_WRITER_GRACE_MS = 15_000;
const RESUME_WRITER_POLL_MS = 500;

export class ClaudeSessionInUseError extends Schema.TaggedError<ClaudeSessionInUseError>()(
  "ClaudeSessionInUseError",
  { sessionId: Schema.String, pid: Schema.Number },
) {
  override get message(): string {
    return `This conversation is open in another Claude Code process (pid ${this.pid}), such as another T3 Code server or the Claude CLI. Resuming it here too would fork its transcript. Stop that process, then send your message again.`;
  }
}

const isClaudeSessionInUse = Schema.is(ClaudeSessionInUseError);

/** The tagged refusal anywhere in a failure's cause chain. */
export const findClaudeSessionInUse = (error: unknown): ClaudeSessionInUseError | undefined => {
  let current = error;
  for (let depth = 0; depth < 8 && typeof current === "object" && current !== null; depth++) {
    if (isClaudeSessionInUse(current)) return current;
    current = (current as { readonly cause?: unknown }).cause;
  }
  return undefined;
};

const RegistryEntry = Schema.fromJsonString(
  Schema.Struct({
    pid: Schema.Number,
    sessionId: Schema.String,
    procStart: Schema.optional(Schema.String),
    pidDomain: Schema.optional(Schema.String),
  }),
);
export type ClaudeRegistryEntry = typeof RegistryEntry.Type;
const decodeRegistryEntry = Schema.decodeUnknownOption(RegistryEntry);

/**
 * `foreign`: proven to be the same live process and not one of this server's (Linux only).
 * `unproven`: something may hold the session but its identity cannot be proven (another pid
 * namespace, or Windows and macOS, where a reused pid looks alike), so it is only logged: a false
 * refusal there would strand the thread with no way out.
 */
export type ClaudeWriterKind = "gone" | "own" | "foreign" | "unproven";

export interface ClaudeProcessProbe {
  readonly classify: (entry: ClaudeRegistryEntry) => Effect.Effect<ClaudeWriterKind>;
}

/** Field 22 of /proc/<pid>/stat; the command name before it can hold spaces and parentheses. */
const procStartTime = (stat: string) => stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19];

export const makeClaudeProcessProbe = Effect.fn("ClaudeSessionWriterGuard.makeProbe")(function* (
  platform: NodeJS.Platform,
  ownPids: ReadonlySet<number>,
) {
  const fs = yield* FileSystem.FileSystem;
  if (platform !== "linux") {
    return {
      classify: (entry) =>
        Effect.sync(() =>
          ownPids.has(entry.pid) ? "own" : isProcessAlive(entry.pid) ? "unproven" : "gone",
        ),
    } satisfies ClaudeProcessProbe;
  }
  const ownDomain = yield* fs.readLink("/proc/self/ns/pid").pipe(
    Effect.map((link) => `linux::${link}`),
    Effect.option,
  );
  return {
    classify: Effect.fnUntraced(function* (entry) {
      // A pid from another namespace names some other process here.
      if (Option.isNone(ownDomain) || entry.pidDomain !== ownDomain.value) return "unproven";
      const stat = yield* fs.readFileString(`/proc/${entry.pid}/stat`).pipe(Effect.option);
      if (Option.isNone(stat)) return "gone";
      if (entry.procStart === undefined) return "unproven";
      if (procStartTime(stat.value) !== entry.procStart) return "gone";
      return ownPids.has(entry.pid) ? "own" : "foreign";
    }),
  } satisfies ClaudeProcessProbe;
});

/**
 * Fails with ClaudeSessionInUseError while another process proven alive still has `sessionId`
 * open, after waiting up to 15 s for it to exit (a crashed server's CLIs exit within about 5 s).
 * Any registry read or parse failure lets the resume through.
 */
export const refuseOtherClaudeWriter = Effect.fn("ClaudeSessionWriterGuard.check")(
  function* (input: {
    readonly claudeHome: string;
    readonly sessionId: string;
    readonly probe: ClaudeProcessProbe;
    readonly threadId: string;
  }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = path.join(input.claudeHome, "sessions");
    const names = yield* fs.readDirectory(directory).pipe(
      Effect.catch((error) =>
        error.reason._tag === "NotFound"
          ? Effect.succeed([])
          : Effect.logWarning("orchestration-v2.claude-session-registry-unreadable", {
              directory,
              cause: error,
            }).pipe(Effect.as([])),
      ),
    );
    // A writer that ended or switched session no longer holds this one.
    const holding = Effect.fnUntraced(function* (name: string) {
      const entry = yield* fs.readFileString(path.join(directory, name)).pipe(
        Effect.map(decodeRegistryEntry),
        Effect.orElseSucceed(() => Option.none<ClaudeRegistryEntry>()),
      );
      if (Option.isNone(entry) || entry.value.sessionId !== input.sessionId) return undefined;
      return { name, entry: entry.value, kind: yield* input.probe.classify(entry.value) };
    });
    const found = yield* Effect.forEach(
      names.filter((name) => name.endsWith(".json")),
      holding,
      { concurrency: 16 },
    );
    type Held = NonNullable<(typeof found)[number]>;
    const foreignOf = (held: ReadonlyArray<Held | undefined>) =>
      held.filter((writer): writer is Held => writer?.kind === "foreign");
    for (const writer of found) {
      if (writer?.kind !== "unproven") continue;
      yield* Effect.logWarning("orchestration-v2.claude-session-other-writer-unproven", {
        threadId: input.threadId,
        sessionId: input.sessionId,
        pid: writer.entry.pid,
      });
    }
    let foreign = foreignOf(found);
    const deadline = (yield* Clock.currentTimeMillis) + RESUME_WRITER_GRACE_MS;
    while (foreign.length > 0 && (yield* Clock.currentTimeMillis) < deadline) {
      yield* Effect.sleep(RESUME_WRITER_POLL_MS);
      foreign = foreignOf(yield* Effect.forEach(foreign, (writer) => holding(writer.name)));
    }
    const pid = foreign[0]?.entry.pid;
    if (pid === undefined) return;
    yield* Effect.logWarning("orchestration-v2.claude-session-resume-refused", {
      threadId: input.threadId,
      sessionId: input.sessionId,
      pid,
    });
    return yield* new ClaudeSessionInUseError({ sessionId: input.sessionId, pid });
  },
);
