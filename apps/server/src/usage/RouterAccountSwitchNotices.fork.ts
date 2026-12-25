import { EventId, type ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { threadAccountChoiceFor } from "@t3tools/contracts/threadAccount.fork";
import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";
import { accountShortLabel } from "@t3tools/shared/hubAccountLabel";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { ThreadAccountRouting } from "../provider/ThreadAccountRouting.fork.ts";
import { forkParked } from "../serverActivation.ts";
import { routerProviderOf } from "./cliproxyApi.ts";
import { hubSourceOf } from "./ThreadAccountService.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

// One hub read for a conversation's switches; a dead hub must not hold the thread's next read.
const READ_TIMEOUT = "5 seconds";
// The router records a switch when the replacement request completes, which for a run's last
// request can be just after the run ends, so each run end reads once more after this.
export const RE_READ_DELAY = "10 seconds";

/** The notice for one router switch; the router's id keeps a re-read from repeating it. */
const accountSwitchItemId = (threadId: ThreadId, switchId: string) =>
  TurnItemId.make(`router-account-switch:${threadId}:${switchId}`);

/**
 * Names router aliases as the account chip does ("work (Pro)"): notices stay in thread history,
 * which guest links and exports show. An alias the listing does not know stays as it is.
 */
const accountSwitchNamer = (
  accounts: ReadonlyArray<UsageLimitSourceAccount>,
  rename: (alias: string) => string,
) => {
  const current = accounts.map((account) =>
    account.routerAlias === undefined
      ? account
      : { ...account, routerAlias: rename(account.routerAlias) as typeof account.routerAlias },
  );
  return (alias: string): string => {
    const account = current.find((entry) => entry.routerAlias === rename(alias));
    return account ? accountShortLabel(account, current) : alias;
  };
};

type SwitchRun = Pick<OrchestrationV2Run, "threadId" | "providerThreadId">;

/**
 * Fork: records a thread notice for each account switch a quota router (0.62+) made after a usage
 * limit. The router reports one once its replacement request completed, so each run's end reads
 * them, and reads again shortly after; the item id dedupes re-reads.
 */
export class RouterAccountSwitchNotices extends Context.Service<
  RouterAccountSwitchNotices,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    /** Records switches the router reported for the run's conversation; returns how many. */
    readonly recordSwitches: (run: SwitchRun) => Effect.Effect<number>;
  }
>()("t3/usage/RouterAccountSwitchNotices.fork/RouterAccountSwitchNotices") {}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSinkV2;
  const sources = yield* UsageLimitSources.UsageLimitSources;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const accountRouting = yield* ThreadAccountRouting;

  const recordSwitches = Effect.fn("RouterAccountSwitchNotices.recordSwitches")(
    function* (run: SwitchRun) {
      const threadId = run.threadId;
      if (run.providerThreadId === null) return 0;
      const records = yield* engine.getThreadRecords(threadId, ["providerThreads"]);
      const thread = records.thread;
      if (thread.deletedAt !== null) return 0;
      const settled = yield* accountRouting.settleMove(thread);
      // The conversation the run used, not the one the next message would go to.
      const providerThread = records.providerThreads.find(
        (candidate) => candidate.id === run.providerThreadId,
      );
      const session = providerThread?.nativeThreadRef?.nativeId;
      const routerProvider = providerThread && routerProviderOf(providerThread.driver);
      if (!session || !routerProvider) return 0;
      const provider = (yield* providers.getProviders).find(
        (candidate) => candidate.instanceId === providerThread.providerInstanceId,
      );
      const source = provider ? hubSourceOf(provider, yield* sources.current) : null;
      if (!source) return 0;
      // A chosen account is pinned only on the hub that its provider currently uses.
      const choice = threadAccountChoiceFor(
        settled ? null : thread.accountChoice,
        providerThread.providerInstanceId,
      );
      if (choice?.sourceId === source.id) return 0;
      const hub = yield* sources.hub(source.id);
      if (hub === null) return 0;
      const switches = yield* sources.accountSwitches(hub, { provider: routerProvider, session });
      if (switches === null || switches.length === 0) return 0;
      const name = accountSwitchNamer(
        source.accounts.filter((account) => account.driver === providerThread.driver),
        yield* sources.routerAlias(source.id),
      );
      const now = yield* DateTime.now;
      const events: Array<OrchestrationV2DomainEvent> = [];
      for (const entry of switches) {
        // The notice says the account ran out of usage; other reasons would need other words.
        if (entry.reason !== "usage_limit") continue;
        const id = accountSwitchItemId(threadId, entry.id);
        if ((yield* projections.getTurnItem({ threadId, itemId: id })) != null) continue;
        const from = name(entry.from);
        const to = name(entry.to);
        const at = DateTime.makeUnsafe(entry.at);
        events.push({
          id: EventId.make(`event:${id}`),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: {
            id,
            threadId,
            runId: null,
            nodeId: null,
            providerThreadId: providerThread.id,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            type: "system_notice",
            status: "completed",
            title: "Account switched",
            message: `Switched from ${from} to ${to}: ${from} ran out of usage.`,
            level: "info",
            accountSwitch: { from, to },
            startedAt: at,
            completedAt: at,
            updatedAt: now,
          },
        });
      }
      if (events.length > 0) yield* sink.write({ events });
      return events.length;
    },
    Effect.timeout(READ_TIMEOUT),
    Effect.catchCause((cause) =>
      Effect.logWarning("Could not record the router's account switches.", { cause }).pipe(
        Effect.as(0),
      ),
    ),
  );

  const start: RouterAccountSwitchNotices["Service"]["start"] = Effect.fn(
    "RouterAccountSwitchNotices.start",
  )(function* () {
    const scope = yield* Scope.Scope;
    // Keyed by thread, so two reads of one thread never record a switch twice.
    const reads = yield* KeyedLock.makeRunner<ThreadId>();
    const read = (run: SwitchRun) =>
      reads.run(run.threadId, recordSwitches(run).pipe(Effect.asVoid));
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) =>
        event.type === "run.updated" &&
        (event.payload.status === "completed" ||
          event.payload.status === "failed" ||
          event.payload.status === "interrupted")
          ? read(event.payload).pipe(
              Effect.andThen(
                Effect.sleep(RE_READ_DELAY).pipe(
                  Effect.andThen(read(event.payload)),
                  Effect.forkIn(scope),
                ),
              ),
            )
          : Effect.void,
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Router account switch event stream failed", { cause }),
        ),
      ),
    );
  });

  return { start, recordSwitches } satisfies RouterAccountSwitchNotices["Service"];
});

export const layer = Layer.effect(RouterAccountSwitchNotices, make);
