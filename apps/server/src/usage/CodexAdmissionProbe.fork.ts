import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import { type ProviderInstanceId, type ServerProviderUsageLimits } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import {
  acceptCodexProbe,
  acceptCodexRejection,
  codexAdmissionVerdict,
  CODEX_DRAIN_SAMPLE_GAP_MS,
  emptyCodexAdmission,
  type CodexAdmissionState,
  type CodexRejection,
} from "./codexAdmission.fork.ts";

const identityParts = (values: readonly (string | undefined)[]) =>
  values.map((part) => (part === undefined ? "-" : `${part.length}:${part}`)).join("");

export const codexLoginIdentity = (email: string, workspaceId: string) =>
  identityParts([email.toLowerCase(), workspaceId]);

export type CodexAdmissionReading =
  | ServerProviderUsageLimits
  | {
      readonly usageLimits: ServerProviderUsageLimits;
      readonly auth?: { readonly email?: string; readonly workspaceId?: string };
    };
type Source = {
  readonly key: string;
  readonly configuration: string;
  readonly epoch: Effect.Effect<string>;
  readonly publishReading?: (reading: CodexAdmissionReading) => Effect.Effect<void>;
  /** The workspace config the instance's sessions launch with; null when the read failed. */
  readonly route?: (cwd: string) => Effect.Effect<Readonly<Record<string, unknown>> | null>;
  readonly read: (
    plan: string | undefined,
    identity: string | undefined,
    nativeRoute: boolean,
  ) => Effect.Effect<CodexAdmissionReading | undefined>;
};
type Cell = {
  state: CodexAdmissionState;
  readonly epoch: string;
  readonly epochId: string;
  loginFingerprint?: string | undefined;
  verifiedIdentity?: string | undefined;
  capturedPlan?: string | undefined;
  identity?: string | undefined;
  email?: string | undefined;
  native?: boolean | undefined;
  readonly running: Set<string>;
  version: number;
  watchUntil: number;
};
export type CodexAdmissionReceipt = {
  readonly generation: string;
  readonly plan?: string | undefined;
};
export type NativeAdmission = ReturnType<typeof codexAdmissionVerdict> &
  CodexAdmissionReceipt & {
    readonly credentialEpoch: string;
    /** The auth home and its login, for comparing with the session that will spend it. */
    readonly credential: { readonly key: string; readonly login?: string | undefined };
    readonly loginFingerprint?: string | undefined;
    readonly identityVerified: boolean;
    readonly nextProbeAt?: number | undefined;
  };

export class CodexAdmissionProbe extends Context.Reference<{
  readonly configured: boolean;
  readonly register: (
    id: ProviderInstanceId,
    source: Source,
  ) => Effect.Effect<void, never, import("effect/Scope").Scope>;
  readonly read: (
    id: ProviderInstanceId,
    nativeRoute?: boolean,
  ) => Effect.Effect<CodexAdmissionReading | undefined>;
  readonly route: (
    id: ProviderInstanceId,
    cwd: string,
  ) => Effect.Effect<Readonly<Record<string, unknown>> | null | undefined>;
  readonly check: (
    id: ProviderInstanceId,
    planOnly: boolean,
    refresh: boolean,
    nativeRoute?: boolean,
  ) => Effect.Effect<NativeAdmission | undefined>;
  readonly setRunning: (
    id: ProviderInstanceId,
    receipt: CodexAdmissionReceipt,
    dispatch: string,
    running: boolean,
  ) => Effect.Effect<void>;
  readonly capture: (
    id: ProviderInstanceId,
    nativeRoute?: boolean,
  ) => Effect.Effect<CodexAdmissionReceipt | undefined>;
  readonly reject: (
    id: ProviderInstanceId,
    receipt: CodexAdmissionReceipt,
    rejection: CodexRejection,
  ) => Effect.Effect<void>;
  readonly changes: Stream.Stream<readonly ProviderInstanceId[]>;
}>("t3/CodexAdmissionProbe", {
  defaultValue: () => ({
    configured: false,
    register: () => Effect.void,
    route: () => Effect.undefined,
    read: () => Effect.undefined,
    check: () => Effect.undefined,
    capture: () => Effect.undefined,
    setRunning: () => Effect.void,
    reject: () => Effect.void,
    changes: Stream.never,
  }),
}) {}

export const layer = Layer.effect(
  CodexAdmissionProbe,
  Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const digest = yield* Digest.Digest;
    const changes = yield* PubSub.unbounded<readonly ProviderInstanceId[]>();
    const generationFor = (source: Source, epoch: string, identity?: string) =>
      digest
        .digestHex(
          Digest.sha256,
          new TextEncoder().encode(identityParts([source.key, epoch, identity])),
        )
        .pipe(Effect.orDie);
    const sources = new Map<ProviderInstanceId, Source>();
    const cells = new Map<string, Cell>();
    const flights = new Map<
      string,
      { readonly cell: Cell; readonly result: Deferred.Deferred<CodexAdmissionReading | undefined> }
    >();
    const notifyCredential = (source: Source) =>
      PubSub.publish(
        changes,
        Array.from(sources).flatMap(([id, candidate]) =>
          candidate.key === source.key ? [id] : [],
        ),
      );
    const verdictKey = (state: CodexAdmissionState, now: number) =>
      identityParts(
        [true, false].map((planOnly) => {
          const verdict = codexAdmissionVerdict(state, now, planOnly);
          return verdict.status === "limited" ? String(verdict.until) : verdict.status;
        }),
      );
    const afterStateChange = Effect.fnUntraced(function* (
      source: Source,
      cell: Cell,
      now: number,
      prior: string,
    ) {
      const current = verdictKey(cell.state, now);
      if (prior !== current) yield* notifyCredential(source);
    });
    const credentialLocks = new Map<string, Semaphore.Semaphore>();
    const cellFor = Effect.fnUntraced(function* (source: Source) {
      let lock = credentialLocks.get(source.key);
      if (!lock) {
        lock = Semaphore.makeUnsafe(1);
        credentialLocks.set(source.key, lock);
      }
      return yield* lock.withPermit(
        Effect.gen(function* () {
          const epoch = yield* source.epoch;
          const old = cells.get(source.key);
          if (old?.epoch === epoch) return old;
          const epochId = yield* generationFor(source, epoch);
          const current = cells.get(source.key);
          if (current?.epoch === epoch) return current;
          const cell: Cell = {
            epoch,
            epochId,
            state: emptyCodexAdmission(epochId),
            version: 0,
            watchUntil: 0,
            running: new Set(),
          };
          cells.set(source.key, cell);
          if (old) {
            yield* notifyCredential(source);
          }
          return cell;
        }),
      );
    });

    const read: (
      id: ProviderInstanceId,
      nativeRoute?: boolean,
    ) => Effect.Effect<CodexAdmissionReading | undefined> = Effect.fn("CodexAdmissionProbe.read")(
      function* (id: ProviderInstanceId, nativeRoute = false) {
        const source = sources.get(id);
        if (!source) return undefined;
        const cell = yield* cellFor(source);
        return yield* Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            const running = flights.get(source.key);
            if (running)
              return yield* restore(
                running.cell === cell
                  ? Deferred.await(running.result).pipe(
                      Effect.flatMap((reading) => {
                        const limits =
                          reading && "usageLimits" in reading ? reading.usageLimits : reading;
                        return nativeRoute && limits?.unavailable?.reason === "unsupported"
                          ? read(id, true)
                          : Effect.succeed(reading);
                      }),
                    )
                  : Deferred.await(running.result).pipe(Effect.andThen(read(id, nativeRoute))),
              );
            const flight = yield* Deferred.make<CodexAdmissionReading | undefined>();
            flights.set(source.key, { cell, result: flight });
            const requestedAt = yield* Clock.currentTimeMillis;
            const version = ++cell.version;
            yield* Effect.gen(function* () {
              const reading = yield* source.read(
                cell.identity ? cell.state.plan : undefined,
                cell.identity,
                nativeRoute || cell.native === true,
              );
              if (sources.get(id) !== source) return;
              const current = yield* cellFor(source);
              if (current !== cell || sources.get(id) !== source) return;
              const observedAt = yield* Clock.currentTimeMillis;
              const prior = verdictKey(cell.state, observedAt);
              const auth = reading && "usageLimits" in reading ? reading.auth : undefined;
              const email = auth?.email?.toLowerCase();
              const identity =
                email && auth?.workspaceId
                  ? codexLoginIdentity(email, auth.workspaceId)
                  : undefined;
              const replaced =
                (email !== undefined && cell.email !== undefined && cell.email !== email) ||
                (identity !== undefined &&
                  cell.identity !== undefined &&
                  cell.identity !== identity);
              if (replaced) {
                cell.state = emptyCodexAdmission(cell.epochId);
                cell.identity = undefined;
                cell.verifiedIdentity = undefined;
                cell.capturedPlan = undefined;
                cell.native = undefined;
                cell.running.clear();
              }
              if (email && email !== cell.email) {
                cell.loginFingerprint = yield* generationFor(source, cell.epoch, email);
              }
              if (identity && identity !== cell.verifiedIdentity) {
                cell.verifiedIdentity = identity;
                cell.state = {
                  ...cell.state,
                  generation: yield* generationFor(source, cell.epoch, identity),
                };
              } else if (replaced && cell.loginFingerprint) {
                cell.state = { ...cell.state, generation: cell.loginFingerprint };
              }
              cell.email = email ?? cell.email;
              cell.identity = identity ?? cell.identity;
              if (replaced) {
                yield* notifyCredential(source);
              }
              const limits = reading && ("usageLimits" in reading ? reading.usageLimits : reading);
              if (
                limits &&
                limits.unavailable?.reason !== "probeFailed" &&
                !limits.needsUsageAccess
              ) {
                cell.native = limits.unavailable?.reason !== "unsupported";
                cell.capturedPlan = limits.planType ?? (identity ? cell.state.plan : undefined);
              }
              // A missing workspace in a successful response gives no permission to borrow the old balance.
              cell.state = acceptCodexProbe(cell.state, {
                requestedAt,
                observedAt,
                verified: identity !== undefined,
                limits: limits ?? {
                  checkedAt: DateTime.formatIso(DateTime.makeUnsafe(observedAt)),
                  windows: [],
                  unavailable: { reason: "probeFailed" },
                },
              });
              yield* afterStateChange(source, cell, observedAt, prior);
              flights.delete(source.key);
              yield* Deferred.succeed(flight, reading);
              if (reading) {
                for (const registered of sources.values()) {
                  if (
                    registered.key === source.key &&
                    registered.configuration === source.configuration
                  ) {
                    yield* registered.publishReading?.(reading) ?? Effect.void;
                  }
                }
              }
              const limited = codexAdmissionVerdict(cell.state, observedAt, true);
              const nextAttempt =
                cell.state.followUpAt ??
                (limited.status === "limited" && !cell.state.latest?.ok
                  ? observedAt + 30_000
                  : undefined);
              const followUpAt =
                nextAttempt === undefined
                  ? undefined
                  : Math.max(
                      observedAt + 1_000,
                      Math.min(
                        nextAttempt,
                        limited.status === "limited" ? limited.until - 1 : Infinity,
                      ),
                    );
              if (
                followUpAt !== undefined &&
                (cell.state.firstFull || followUpAt < cell.watchUntil || cell.running.size > 0) &&
                (limited.status !== "limited" || followUpAt < limited.until)
              ) {
                yield* Effect.gen(function* () {
                  yield* Effect.sleep(Math.max(0, followUpAt - observedAt));
                  if (
                    cells.get(source.key) === cell &&
                    version === cell.version &&
                    (cell.state.firstFull ||
                      cell.running.size > 0 ||
                      (yield* Clock.currentTimeMillis) < cell.watchUntil)
                  ) {
                    const activeId = [...sources].find(
                      ([, registered]) =>
                        registered.key === source.key &&
                        registered.configuration === source.configuration,
                    )?.[0];
                    if (activeId) yield* read(activeId);
                  }
                }).pipe(Effect.forkIn(scope), Effect.asVoid);
              }
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  if (flights.get(source.key)?.result === flight) flights.delete(source.key);
                }).pipe(Effect.andThen(Deferred.succeed(flight, undefined))),
              ),
              Effect.interruptible,
              Effect.forkIn(scope),
            );
            return yield* restore(Deferred.await(flight));
          }),
        );
      },
    );
    return {
      configured: true,
      register: Effect.fn("CodexAdmissionProbe.register")((id, source) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            sources.set(id, source);
          }),
          () =>
            Effect.sync(() => {
              if (sources.get(id) === source) sources.delete(id);
            }),
        ),
      ),
      read,
      route: Effect.fn("CodexAdmissionProbe.route")((id, cwd) =>
        Effect.suspend(() => sources.get(id)?.route?.(cwd) ?? Effect.undefined),
      ),
      check: Effect.fn("CodexAdmissionProbe.check")(function* (id, planOnly, refresh, nativeRoute) {
        const source = sources.get(id);
        if (!source) return undefined;
        const initial = yield* cellFor(source);
        const now = yield* Clock.currentTimeMillis;
        const captured = codexAdmissionVerdict(initial.state, now, planOnly);
        // Stored evidence only ever holds: a check that would admit reads first, so no run is
        // released on old evidence and a plan-only read arms the drain watch. A credential
        // without evidence reads too. Concurrent checks share one read.
        const probe =
          refresh || initial.state.latest === undefined || captured.status !== "limited";
        const describe = (cell: Cell, key: string) => ({
          generation: cell.state.generation,
          plan: cell.state.plan,
          credentialEpoch: cell.epochId,
          credential: { key, login: cell.email },
          loginFingerprint: cell.loginFingerprint,
          identityVerified: cell.verifiedIdentity !== undefined,
          nextProbeAt: cell.state.latest?.ok
            ? Math.min(
                cell.state.followUpAt ?? Infinity,
                cell.state.latest.observedAt + CODEX_DRAIN_SAMPLE_GAP_MS / 2,
              )
            : undefined,
        });
        // Decided on what was captured: re-reading the cell or clock here could let a deadline
        // pass, or a credential change, between the decision and the answer.
        if (!probe) return { ...captured, ...describe(initial, source.key) };
        if (planOnly)
          initial.watchUntil = Math.max(initial.watchUntil, now + CODEX_DRAIN_SAMPLE_GAP_MS);
        const timedOut = Option.isNone(
          yield* read(id, nativeRoute).pipe(Effect.timeoutOption("8 seconds")),
        );
        const current = sources.get(id);
        if (!current) return undefined;
        const cell = yield* cellFor(current);
        const verdict = codexAdmissionVerdict(cell.state, yield* Clock.currentTimeMillis, planOnly);
        return {
          ...(timedOut && verdict.status !== "limited" ? { status: "unknown" as const } : verdict),
          ...describe(cell, current.key),
        };
      }),
      capture: Effect.fn("CodexAdmissionProbe.capture")(function* (id, nativeRoute) {
        const source = sources.get(id);
        if (!source) return undefined;
        const { state, native, capturedPlan } = yield* cellFor(source);
        if (nativeRoute === false || (native !== true && nativeRoute !== true)) return undefined;
        return { generation: state.generation, plan: capturedPlan };
      }),
      setRunning: Effect.fn("CodexAdmissionProbe.setRunning")(
        function* (id, receipt, dispatch, running) {
          const source = sources.get(id);
          if (!source) return;
          const cell = yield* cellFor(source);
          if (cell.state.generation !== receipt.generation) return;
          if (running) cell.running.add(dispatch);
          else cell.running.delete(dispatch);
        },
      ),
      reject: Effect.fn("CodexAdmissionProbe.reject")(function* (id, receipt, rejection) {
        const source = sources.get(id);
        if (!source) return;
        const cell = yield* cellFor(source);
        if (cell.state.generation !== receipt.generation) return;
        const now = yield* Clock.currentTimeMillis;
        const prior = verdictKey(cell.state, now);
        cell.state = acceptCodexRejection(cell.state, { ...rejection, plan: receipt.plan });
        yield* afterStateChange(source, cell, now, prior);
      }),
      changes: Stream.fromPubSub(changes),
    };
  }),
);
