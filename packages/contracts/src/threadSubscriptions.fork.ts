import * as Schema from "effect/Schema";

import { EnvironmentId, IsoDateTime, ThreadId } from "./baseSchemas.ts";

/** Fork: a thread whose finished turns this thread reads as batched reports. */
export const ThreadSubscription = Schema.Struct({
  threadId: ThreadId,
  /** Saving refuses a linked environment for now; the field keeps the refusal readable. */
  environmentId: Schema.optional(EnvironmentId),
  /** Server-assigned: only turns that end after this time are reported. */
  boundAt: Schema.optional(IsoDateTime),
});
export type ThreadSubscription = typeof ThreadSubscription.Type;

const MAX_SUBSCRIPTIONS = Schema.isMaxLength(100);

export const ThreadSubscriptionFields = {
  subscribeTo: Schema.optional(Schema.Array(ThreadSubscription).check(MAX_SUBSCRIPTIONS)),
  /** Null leaves the reports for the thread's next turn instead of waking it. */
  subscriptionDeliverWithinMinutes: Schema.optional(
    Schema.NullOr(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 1440 }))),
  ),
};

const { boundAt: _, ...SubscribeToEntry } = ThreadSubscription.fields;

/** The same two settings as a command or tool takes them, without what only the server sets. */
export const SubscribeToFields = {
  ...ThreadSubscriptionFields,
  subscribeTo: Schema.optional(
    Schema.Array(Schema.Struct(SubscribeToEntry)).check(MAX_SUBSCRIPTIONS),
  ),
};

/** What `t3_thread_configure` reads back. */
export const ThreadSubscriptionReadFields = {
  subscribeTo: Schema.optional(
    Schema.Array(
      Schema.Struct({ ...ThreadSubscription.fields, blocked: Schema.optional(Schema.String) }),
    ),
  ),
  subscriptionDeliverWithinMinutes: ThreadSubscriptionFields.subscriptionDeliverWithinMinutes,
  subscribers: Schema.optional(Schema.Array(ThreadId)),
};
