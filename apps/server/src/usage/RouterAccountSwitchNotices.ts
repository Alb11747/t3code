import {
  EventId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type ThreadId,
  TurnItemId,
  threadAccountChoiceFor,
  type UsageLimitSourceAccount,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { forkParked } from "../serverActivation.ts";
import { routerProviderOf } from "./cliproxyApi.ts";
import { accountNamesIn, hubSourceOf } from "./ThreadAccountService.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

// One hub read for a conversation's switches; a dead hub must not hold the thread's next read.
const READ_TIMEOUT = "5 seconds";

/** The notice for one router switch; the router's id keeps a re-read from repeating it. */
const accountSwitchItemId = (threadId: ThreadId, switchId: string) =>
  TurnItemId.make(`router-account-switch:${threadId}:${switchId}`);

/**
 * Names for router aliases, as T3 shows hub accounts elsewhere. An alias the listing does not
 * know stays as it is: nothing better names it.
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
  const nameOf = accountNamesIn(current);
  return (alias: string): string => {
    const account = current.find((entry) => entry.routerAlias === rename(alias));
    return (account && nameOf(account)) ?? alias;
  };
};

/**
 * Fork: records a thread notice for each account switch a quota router (0.62+) made after a usage
 * limit. The router reports one once its replacement request succeeded, before the run ends, so
 * each run's end reads them; the item id dedupes re-reads.
 */
export class RouterAccountSwitchNotices extends Context.Service<
  RouterAccountSwitchNotices,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    /** Records switches the router reported for the run's conversation; returns how many. */
    readonly recordSwitches: (
      run: Pick<OrchestrationV2Run, "threadId" | "modelSelection">,
    ) => Effect.Effect<number>;
  }
>()("t3/usage/RouterAccountSwitchNotices") {}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSinkV2;
  const sources = yield* UsageLimitSources.UsageLimitSources;
  const providers = yield* ProviderRegistry.ProviderRegistry;

  const recordSwitches = Effect.fn("RouterAccountSwitchNotices.recordSwitches")(
    function* (run: Pick<OrchestrationV2Run, "threadId" | "modelSelection">) {
      const threadId = run.threadId;
      const thread = yield* projections.findThread(threadId);
      if (thread == null || thread.deletedAt !== null) return 0;
      const providerThread = yield* engine
        .resolveMessageProviderThread(threadId, run.modelSelection)
        .pipe(Effect.orElseSucceed(() => undefined));
      const session = providerThread?.nativeThreadRef?.nativeId;
      const routerProvider = providerThread && routerProviderOf(providerThread.driver);
      if (!session || !routerProvider) return 0;
      const snapshots = yield* sources.current;
      const choice = threadAccountChoiceFor(
        thread.accountChoice,
        providerThread.providerInstanceId,
      );
      const provider = (yield* providers.getProviders).find(
        (candidate) => candidate.instanceId === providerThread.providerInstanceId,
      );
      const source =
        (choice && snapshots.find((snapshot) => snapshot.id === choice.sourceId)) ??
        (provider ? hubSourceOf(provider, snapshots) : null);
      if (!source) return 0;
      const hub = yield* sources.hub(source.id);
      if (hub === null) return 0;
      const switches = yield* sources.accountSwitches(hub, { provider: routerProvider, session });
      if (switches === null || switches.length === 0) return 0;
      const name = accountSwitchNamer(source.accounts, yield* sources.routerAlias(source.id));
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
    // Keyed by thread, so two runs ending together never record one switch twice.
    const reads = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) =>
        event.type === "run.updated" &&
        (event.payload.status === "completed" ||
          event.payload.status === "failed" ||
          event.payload.status === "interrupted")
          ? reads.run(event.threadId, recordSwitches(event.payload).pipe(Effect.asVoid))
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
