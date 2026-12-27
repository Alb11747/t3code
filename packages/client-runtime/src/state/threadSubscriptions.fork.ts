import { threadSubscriptionBlockReason } from "@t3tools/contracts/threadSubscriptionAccess.fork";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  sameSubscription,
  type ThreadSubscription,
} from "@t3tools/contracts/threadSubscriptions.fork";
import { parseThreadLinkHref, replaceThreadLinks } from "@t3tools/shared/threadLinks";
import * as Atom from "effect/reactivity/Atom";
import { mSource, msg } from "gt-i18n";
import type { M } from "gt-i18n";

import { threadLinkCandidates } from "../threadLinkPicker.ts";
import { parseThreadKey, threadKey } from "./entities.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { filterSearchableThreads, threadTitleMatchesQuery } from "./threadSearch.ts";

export interface ThreadSubscriptionRow {
  readonly environmentId?: EnvironmentId;
  readonly threadId: ThreadId;
  readonly title: string | null;
  readonly blocked?: string | undefined;
}

/** What one save changes; `subscribeTo` replaces the whole list. */
export interface ThreadSubscriptionEdit {
  readonly subscribeTo?: ReadonlyArray<ThreadSubscription>;
  readonly subscriptionDeliverWithinMinutes?: number | null;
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
      if (entry.environmentId !== undefined)
        return {
          threadId: entry.threadId,
          environmentId: entry.environmentId,
          title: `${entry.environmentId} / ${entry.threadId}`,
        };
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
      .filter((thread) =>
        thread.subscribeTo?.some((entry) => sameSubscription(entry, { threadId })),
      )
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
      sameSubscription(row, other) && row.title === other.title && row.blocked === other.blocked
    );
  });

/** Views by thread, given an environment's thread shells. */
export function createThreadSubscriptionsAtoms(
  environmentThreadsAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<ReadonlyArray<OrchestrationV2ThreadShell>>,
) {
  // Streaming replaces shells constantly; the view keeps its identity unless what it shows changes.
  const family = Atom.family((key: string) => {
    const ref = parseThreadKey(key);
    return Atom.make((get) =>
      deriveThreadSubscriptions(ref.threadId, get(environmentThreadsAtom(ref.environmentId))),
    ).pipe(
      Atom.withEquality(
        (a: ThreadSubscriptionsView, b: ThreadSubscriptionsView) =>
          a.loaded === b.loaded &&
          a.subscribeTo === b.subscribeTo &&
          a.deliverWithinMinutes === b.deliverWithinMinutes &&
          sameRows(a.sources, b.sources) &&
          sameRows(a.subscribers, b.subscribers),
      ),
      Atom.withLabel(`thread-subscriptions:${key}`),
    );
  });
  return (ref: ScopedThreadRef) => family(threadKey(ref));
}

/** Changes whenever a saved edit shows, so a client can hold the next edit until then. */
export const subscriptionsShownKey = (view: ThreadSubscriptionsView): string =>
  JSON.stringify([view.subscribeTo.map(subscriptionKey), view.deliverWithinMinutes]);

export const subscriptionKey = (row: ThreadSubscription) =>
  JSON.stringify([row.environmentId, row.threadId]);

export function editSources(
  current: ReadonlyArray<ThreadSubscription>,
  target: ThreadSubscription,
  remove = false,
): ThreadSubscriptionEdit {
  const kept = current.filter((entry) => !sameSubscription(entry, target));
  return {
    subscribeTo: (remove ? kept : [...kept, target]).map(({ threadId, environmentId }) =>
      environmentId === undefined ? { threadId } : { threadId, environmentId },
    ),
  };
}

export function pastedSubscription(
  query: string,
  here: EnvironmentId,
  current: ReadonlyArray<ThreadSubscription>,
): ScopedThreadRef | undefined {
  const text = query.trim();
  if (!text.includes("://")) return undefined;
  const bare = parseThreadLinkHref(text);
  const links = bare === null ? [] : [bare];
  if (!bare)
    replaceThreadLinks(text, (link) => {
      links.push(link);
      return undefined;
    });
  const link = links[0];
  if (links.length !== 1 || !link?.environmentId || link.environmentId === here) return undefined;
  const target = { threadId: link.threadId, environmentId: link.environmentId };
  return current.some((row) => sameSubscription(row, target)) ? undefined : target;
}

const DEADLINE_CHOICES: ReadonlyArray<number> = [15, 60, 240, 1440];

/** The deadlines to offer; null is the next turn. One set elsewhere stays in the list. */
export const subscriptionDeadlineChoices = (
  current: number | null,
): ReadonlyArray<number | null> => [
  null,
  ...DEADLINE_CHOICES,
  ...(current === null || DEADLINE_CHOICES.includes(current) ? [] : [current]),
];

export const subscriptionDeadlineLabel = (minutes: number | null, resolve: M = mSource): string =>
  minutes === null
    ? resolve(msg("Next turn"))
    : minutes > 0 && minutes % 60 === 0
      ? resolve(msg`Within ${{ hours: minutes / 60 }} h`)
      : resolve(msg`Within ${{ minutes }} min`);

/** A phone's sheet draws every row, so it shows the newest matches and search finds the rest. */
const MAX_CANDIDATES = 50;

/** Active threads of the listener's own environment it could still subscribe to, newest first. */
export function subscriptionCandidates(
  threads: ReadonlyArray<EnvironmentThreadShell>,
  listener: ScopedThreadRef,
  subscribeTo: ReadonlyArray<ThreadSubscription>,
  query: string,
  projectNameOf: (thread: EnvironmentThreadShell) => string | undefined,
): ReadonlyArray<EnvironmentThreadShell> {
  const taken = new Set([
    listener.threadId,
    ...subscribeTo.flatMap((entry) => (entry.environmentId === undefined ? [entry.threadId] : [])),
  ]);
  return threadLinkCandidates(
    filterSearchableThreads(threads),
    listener.environmentId,
    (thread) =>
      !taken.has(thread.id) &&
      threadTitleMatchesQuery(`${thread.title} ${projectNameOf(thread) ?? ""}`, query),
  ).candidates.slice(0, MAX_CANDIDATES);
}
