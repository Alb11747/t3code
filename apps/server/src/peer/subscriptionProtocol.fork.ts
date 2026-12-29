import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Schema from "effect/Schema";

// ProjectionStore needs the wire contract without loading ThreadManagementService via the tool.
export const PeerSubscription = {
  name: "t3_peer_subscription",
  success: Schema.Struct({
    subscribed: Schema.Boolean,
    next: Schema.Array(Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId })),
  }),
} as const;
