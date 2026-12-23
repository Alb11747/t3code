import { useAtomValue } from "@effect/atom-react";
import { parseThreadKey, threadKey } from "@t3tools/client-runtime/state/entities";
import {
  threadSubscriptionBlockReason,
  type OrchestrationV2ThreadShell,
  type ScopedThreadRef,
  type ThreadId,
  type ThreadSubscription,
} from "@t3tools/contracts";
import { Atom } from "effect/reactivity";

import { environmentThreadShells } from "./threads";

export interface ThreadSubscriptionRow {
  readonly threadId: ThreadId;
  readonly title: string | null;
  readonly blocked?: string | undefined;
}

export interface ThreadSubscriptionsView {
  /** False until the thread's own shell has loaded, so nothing is edited from a guess. */
  readonly loaded: boolean;
  readonly subscribeTo: ReadonlyArray<ThreadSubscription>;
  readonly sources: ReadonlyArray<ThreadSubscriptionRow>;
  readonly deliverWithinMinutes: number | null;
  readonly subscribers: ReadonlyArray<ThreadSubscriptionRow>;
}

type Shell = Pick<
  OrchestrationV2ThreadShell,
  "title" | "subscribeTo" | "subscriptionDeliverWithinMinutes"
> &
  Parameters<typeof threadSubscriptionBlockReason>[0];

export function deriveThreadSubscriptions(
  threadId: ThreadId,
  shells: ReadonlyArray<Shell>,
): ThreadSubscriptionsView {
  const listener = shells.find((thread) => thread.id === threadId);
  const subscribeTo = listener?.subscribeTo ?? [];
  return {
    loaded: listener !== undefined,
    subscribeTo,
    sources: subscribeTo.map((entry) => {
      const source = shells.find((thread) => thread.id === entry.threadId);
      return {
        threadId: entry.threadId,
        title: source?.title ?? null,
        // A client may not hold an old settled source's shell; only the server knows it is gone.
        blocked:
          listener === undefined || source === undefined
            ? undefined
            : threadSubscriptionBlockReason(listener, source),
      };
    }),
    deliverWithinMinutes: listener?.subscriptionDeliverWithinMinutes ?? null,
    subscribers: shells
      .filter((thread) => thread.subscribeTo?.some((entry) => entry.threadId === threadId))
      .map(({ id, title }) => ({ threadId: id, title })),
  };
}

const sameRows = (
  a: ReadonlyArray<ThreadSubscriptionRow>,
  b: ReadonlyArray<ThreadSubscriptionRow>,
) =>
  a.length === b.length &&
  a.every((row, index) => {
    const other = b[index]!;
    return (
      row.threadId === other.threadId && row.title === other.title && row.blocked === other.blocked
    );
  });

// Streaming replaces shells constantly; the view keeps its identity unless what it shows changes.
const threadSubscriptionsAtomFamily = Atom.family((key: string) => {
  const ref = parseThreadKey(key);
  return Atom.make((get) =>
    deriveThreadSubscriptions(
      ref.threadId,
      get(environmentThreadShells.environmentThreadsAtom(ref.environmentId)),
    ),
  ).pipe(
    Atom.withEquality(
      (a: ThreadSubscriptionsView, b: ThreadSubscriptionsView) =>
        a.loaded === b.loaded &&
        a.subscribeTo === b.subscribeTo &&
        a.deliverWithinMinutes === b.deliverWithinMinutes &&
        sameRows(a.sources, b.sources) &&
        sameRows(a.subscribers, b.subscribers),
    ),
    Atom.withLabel(`web-thread-subscriptions:${key}`),
  );
});

export const useThreadSubscriptions = (ref: ScopedThreadRef): ThreadSubscriptionsView =>
  useAtomValue(threadSubscriptionsAtomFamily(threadKey(ref)));
