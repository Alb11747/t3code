import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageLimits } from "@t3tools/contracts/providerUsageLimits";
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
  acceptCodexDrainProbe,
  acceptCodexProbe,
  acceptCodexRejection,
  activeCodexDrains,
  codexAdmissionVerdict,
  CODEX_DRAIN_SAMPLE_GAP_MS,
  emptyCodexAdmission,
  invalidateCodexDrainSamples,
  pruneCodexDrainEvidence,
  type CodexAdmissionState,
  type CodexDrainEvidence,
  type CodexRejection,
} from "./codexAdmission.fork.ts";

const CODEX_ADMISSION_READ_TIMEOUT = "8 seconds";

const identityParts = (values: readonly (string | undefined)[]) =>
  values.map((part) => (part === undefined ? "-" : `${part.length}:${part}`)).join("");

export const codexLoginIdentity = (email: string, workspaceId: string) =>
  identityParts([email.toLowerCase(), workspaceId]);

export type CodexAdmissionReading =
  | ServerProviderUsageLimits
  | {
      readonly usageLimits: ServerProviderUsageLimits;
      /** Explicit null means the plan was missing from the current reading. */
      readonly drainPlan?: string | null;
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
  drainIdentity?: string | undefined;
  drainPlan?: string | undefined;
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
    const drainEvidence = new Map<string, Map<string, CodexDrainEvidence>>();
    const drainsFor = (cell: Cell, now: number) =>
      activeCodexDrains(
        drainEvidence.get(cell.drainIdentity ?? "")?.get(cell.drainPlan ?? "") ?? new Map(),
        now,
      );
    // An unbound cell can match any live latch until it verifies an identity.
    const latestPossibleDrainReset = (cell: Cell | undefined, now: number) => {
      const plans =
        cell?.drainIdentity === undefined
          ? [...drainEvidence.values()].flatMap((plans) => [...plans.values()])
          : [...(drainEvidence.get(cell.drainIdentity)?.values() ?? [])];
      return Math.max(
        -Infinity,
        ...plans.flatMap((evidence) => [...activeCodexDrains(evidence, now).values()]),
      );
    };
    const latchResetFor = (cell: Cell | undefined, now: number, nativeRoute = false) => {
      if (cell?.native === false && !nativeRoute) return -Infinity;
      return cell?.drainPlan !== undefined
        ? Math.max(-Infinity, ...drainsFor(cell, now).values())
        : latestPossibleDrainReset(cell, now);
    };
    const pendingLatchRechecks = new Map<string, { nativeRoute: boolean }>();
    // The latch outlives cells and short sampling watches. Only this timer owns its re-arm.
    const armLatchRecheck: (key: string, nativeRoute?: boolean) => Effect.Effect<void> =
      Effect.fnUntraced(function* (key, nativeRoute = false) {
        const now = yield* Clock.currentTimeMillis;
        const cell = cells.get(key);
        nativeRoute ||= cell?.native === true;
        const pending = pendingLatchRechecks.get(key);
        if (pending) {
          pending.nativeRoute ||= nativeRoute;
          return;
        }
        const activeId = () => [...sources].find(([, source]) => source.key === key)?.[0];
        if (
          activeId() === undefined ||
          now + CODEX_USAGE_RECHECK_MS >= latchResetFor(cell, now, nativeRoute)
        )
          return;

        const recheck = { nativeRoute };
        pendingLatchRechecks.set(key, recheck);
        yield* Effect.gen(function* () {
          yield* Effect.sleep(CODEX_USAGE_RECHECK_MS);
          const id = activeId();
          const at = yield* Clock.currentTimeMillis;
          if (id === undefined || at >= latchResetFor(cells.get(key), at, recheck.nativeRoute))
            return;
          yield* read(id, recheck.nativeRoute).pipe(
            Effect.timeoutOption(CODEX_ADMISSION_READ_TIMEOUT),
          );
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              pendingLatchRechecks.delete(key);
            }),
          ),
          // A defect in the body would skip this re-arm and stop the key's chain; `read` has no
          // failure channel and only its orDie digests can die, so that is accepted.
          Effect.andThen(Effect.suspend(() => armLatchRecheck(key, recheck.nativeRoute))),
          Effect.interruptible,
          Effect.forkIn(scope),
          Effect.asVoid,
        );
      }, Effect.uninterruptible);
    const verdictFor = (cell: Cell, now: number, planOnly: boolean) => {
      const verdict = codexAdmissionVerdict(
        cell.state,
        now,
        planOnly,
        drainsFor(cell, now).values(),
      );
      return planOnly &&
        verdict.status === "available" &&
        cell.drainPlan === undefined &&
        Number.isFinite(latestPossibleDrainReset(cell, now))
        ? { status: "unknown" as const }
        : verdict;
    };
    const flights = new Map<
      string,
      { readonly cell: Cell; readonly result: Deferred.Deferred<CodexAdmissionReading | undefined> }
    >();
    const notifyCredential = (source: Source, account?: Cell, includeUnbound = false) =>
      PubSub.publish(
        changes,
        Array.from(sources).flatMap(([id, candidate]) => {
          const bound = cells.get(candidate.key);
          const sameIdentity =
            account?.drainIdentity !== undefined && bound?.drainIdentity === account.drainIdentity;
          const matches = sameIdentity && bound?.drainPlan === account?.drainPlan;
          const couldMatch =
            bound?.native !== false &&
            (bound?.drainIdentity === undefined || (sameIdentity && bound.drainPlan === undefined));
          return candidate.key === source.key || matches || (includeUnbound && couldMatch)
            ? [id]
            : [];
        }),
      );
    const verdictKey = (cell: Cell, now: number) =>
      identityParts(
        [true, false].map((planOnly) => {
          const verdict = verdictFor(cell, now, planOnly);
          return verdict.status === "limited" ? String(verdict.until) : verdict.status;
        }),
      );
    const afterStateChange = Effect.fnUntraced(function* (
      source: Source,
      cell: Cell,
      now: number,
      prior: string,
      drainChanged = false,
      drainCleared = false,
    ) {
      if (drainChanged || prior !== verdictKey(cell, now))
        yield* notifyCredential(source, drainChanged ? cell : undefined, drainCleared);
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
          yield* armLatchRecheck(source.key, old?.native === true);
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
              const prior = verdictKey(cell, observedAt);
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
                cell.drainIdentity = undefined;
                cell.drainPlan = undefined;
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
              const observedPlan =
                reading && "usageLimits" in reading && reading.drainPlan !== undefined
                  ? reading.drainPlan
                  : limits?.planType;
              const probe = {
                requestedAt,
                observedAt,
                verified: identity !== undefined,
                limits: limits ?? {
                  checkedAt: DateTime.formatIso(DateTime.makeUnsafe(observedAt)),
                  windows: [],
                  unavailable: { reason: "probeFailed" as const },
                },
              };
              if (identity && cell.drainIdentity !== identity) {
                cell.drainIdentity = identity;
                cell.drainPlan = undefined;
              }
              let drainChanged = false;
              let drainCleared = false;
              if (
                identity &&
                observedPlan &&
                observedPlan !== "unknown" &&
                limits &&
                !limits.unavailable &&
                !limits.needsUsageAccess
              ) {
                cell.drainPlan = observedPlan;
                for (const [account, plans] of drainEvidence) {
                  for (const [plan, evidence] of plans) {
                    const live = pruneCodexDrainEvidence(evidence, observedAt);
                    if (live.size === 0) plans.delete(plan);
                    else if (live.size !== evidence.size) plans.set(plan, live);
                  }
                  if (plans.size === 0) drainEvidence.delete(account);
                }
                const plans = drainEvidence.get(identity) ?? new Map<string, CodexDrainEvidence>();
                const before = plans.get(observedPlan) ?? new Map();
                const after = acceptCodexDrainProbe(before, probe);
                plans.set(observedPlan, after);
                drainEvidence.set(identity, plans);
                const oldDrains = activeCodexDrains(before, observedAt);
                const newDrains = activeCodexDrains(after, observedAt);
                drainCleared = [...oldDrains.keys()].some((kind) => !newDrains.has(kind));
                drainChanged = drainCleared || oldDrains.size !== newDrains.size;
              }
              if (!identity && cell.drainIdentity && cell.drainPlan) {
                const plans = drainEvidence.get(cell.drainIdentity);
                const evidence = plans?.get(cell.drainPlan);
                if (evidence)
                  plans?.set(cell.drainPlan, invalidateCodexDrainSamples(evidence, requestedAt));
              }
              const activeDrains = drainsFor(cell, observedAt);
              cell.state = acceptCodexProbe(cell.state, probe, activeDrains);
              if (drainChanged) {
                for (const registered of sources.values()) yield* armLatchRecheck(registered.key);
              } else {
                yield* armLatchRecheck(source.key);
              }
              yield* afterStateChange(source, cell, observedAt, prior, drainChanged, drainCleared);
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
              const limited = verdictFor(cell, observedAt, true);
              const nextAttempt =
                cell.state.followUpAt ??
                (limited.status === "limited" &&
                !cell.state.latest?.ok &&
                !Number.isFinite(latchResetFor(cell, observedAt))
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
                  yield* Effect.sleep(followUpAt - observedAt);
                  const now = yield* Clock.currentTimeMillis;
                  if (
                    cells.get(source.key) !== cell ||
                    cell.version !== version ||
                    !(cell.state.firstFull || cell.running.size > 0 || now < cell.watchUntil)
                  )
                    return;
                  const activeId = [...sources].find(
                    ([, registered]) =>
                      registered.key === source.key &&
                      registered.configuration === source.configuration,
                  )?.[0];
                  if (activeId) yield* read(activeId, nativeRoute || cell.native === true);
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
          }).pipe(Effect.andThen(armLatchRecheck(source.key))),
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
        const captured = verdictFor(initial, now, planOnly);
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
        const reading = yield* read(id, nativeRoute).pipe(
          Effect.timeoutOption(CODEX_ADMISSION_READ_TIMEOUT),
        );
        // A failed read already leaves the cell unknown; an abandoned one (the source re-registered
        // mid-read) leaves its older state, which must not admit without a fresh reading.
        const unread = Option.isNone(reading) || reading.value === undefined;
        const current = sources.get(id);
        if (!current) return undefined;
        const cell = yield* cellFor(current);
        const verdict = verdictFor(cell, yield* Clock.currentTimeMillis, planOnly);
        return {
          ...(unread && verdict.status !== "limited" ? { status: "unknown" as const } : verdict),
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
        const prior = verdictKey(cell, now);
        cell.state = acceptCodexRejection(cell.state, { ...rejection, plan: receipt.plan });
        yield* afterStateChange(source, cell, now, prior);
      }),
      changes: Stream.fromPubSub(changes),
    };
  }),
);
