import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  linkOriginIsFenced,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import {
  type LinkedSubscriber,
  sameSubscription,
  type ThreadSubscription,
} from "@t3tools/contracts/threadSubscriptions.fork";
import type { ThreadSubscriptionEndpoint } from "@t3tools/contracts/threadSubscriptionAccess.fork";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { PeerMcpClient } from "../peer/PeerMcpClient.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { PeerSubscriptionTool } from "../peer/reportToProtocol.fork.ts";
import { isReportToRecipient } from "./DispatchModeLimit.ts";

// Only the peer handler and the outbox can change this routing cache. A client metadata
// command cannot grant itself a subscription by editing the source.
export const Registration = Context.Reference<
  { readonly entry: LinkedSubscriber; readonly remove: boolean } | undefined
>("t3/LinkedSubscriptions/Registration", { defaultValue: () => undefined });

export function registrationPatch(
  thread: Pick<OrchestrationV2ThreadShell, "linkedSubscribers">,
  change: typeof Registration.Service,
) {
  if (change === undefined) return {};
  const { entry, remove } = change;
  const kept = (thread.linkedSubscribers ?? []).filter(
    (row) => !sameSubscription(row, entry) || (remove && row.boundAt !== entry.boundAt),
  );
  return { linkedSubscribers: remove ? kept : [...kept, entry] };
}

export const subscriptionPeers = Effect.gen(function* () {
  const peers = Option.getOrUndefined(yield* Effect.serviceOption(PeerMcpClient));
  const links = Option.getOrUndefined(yield* Effect.serviceOption(PeerLinks));
  if (peers === undefined || links === undefined) return undefined;
  return {
    allowed: (id: EnvironmentId) =>
      links.disabled === undefined
        ? links.get(id).pipe(
            Effect.zipWith(
              DateTime.now,
              (link, now) =>
                Option.isSome(link) &&
                link.value.access === "full-access" &&
                DateTime.isGreaterThan(link.value.expiresAt, now),
            ),
            Effect.orElseSucceed(() => false),
          )
        : Effect.succeed(false),
    call: peers.call,
  };
});

export type SubscriptionPeers = Effect.Success<typeof subscriptionPeers>;

export const linkedListenerAllowed = (thread: ThreadSubscriptionEndpoint) =>
  thread.deletedAt === null &&
  thread.archivedAt === null &&
  isReportToRecipient(thread) &&
  !(thread.linkOrigin && linkOriginIsFenced(thread.linkOrigin));

export const visitPeer = Effect.fn("LinkedSubscriptions.visitPeer")(function* (
  peers: SubscriptionPeers,
  here: EnvironmentId | undefined,
  listener: OrchestrationV2ThreadShell,
  source: ThreadSubscription,
  register: boolean,
) {
  const environmentId = source.environmentId;
  if (here === undefined || peers === undefined || environmentId === undefined)
    return yield* Effect.fail("Linked subscription isn't supported yet on this server.");
  if (
    environmentId === here ||
    (register && !linkedListenerAllowed(listener)) ||
    (listener.linkOrigin && linkOriginIsFenced(listener.linkOrigin))
  )
    return yield* Effect.fail("This thread cannot subscribe across environments.");
  if (!(yield* peers.allowed(environmentId)))
    return yield* Effect.fail("A full-access link to the source is required.");
  const reply = yield* peers
    .call({
      environmentId,
      tool: PeerSubscriptionTool.name,
      success: PeerSubscriptionTool.successSchema,
      arguments: { action: register ? "register" : "inspect", threadId: source.threadId },
      sender: { environmentId: here, threadId: listener.id, title: listener.title },
      limits: { runtimeMode: listener.runtimeMode, interactionMode: listener.interactionMode },
    })
    .pipe(
      Effect.mapError((error) => `Cannot check the linked subscription. ${error.message}`),
      Effect.timeoutOrElse({
        duration: "15 seconds",
        orElse: () => Effect.fail("The linked environment did not confirm the subscription."),
      }),
    );
  return reply.next.map((ref) => (ref.environmentId === here ? { threadId: ref.threadId } : ref));
});

export function nextRecipients(
  thread: OrchestrationV2ThreadShell,
  local: ReadonlyArray<ThreadId>,
  owner = thread.reportTo,
): ThreadSubscription[] {
  return [
    ...local.map((threadId) => ({ threadId })),
    ...(thread.linkedSubscribers ?? []),
    ...(owner == null || owner.on === "never" ? [] : [owner]),
  ];
}
