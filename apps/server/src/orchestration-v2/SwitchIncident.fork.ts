import { CommandId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { forkParked } from "../serverActivation.ts";
import { UsageLimitSources } from "../usage/UsageLimitSources.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";

const decode = Schema.decodeUnknownOption(
  Schema.Struct({
    tripped: Schema.Literal(true),
    generation: Schema.String,
    incident: Schema.Struct({
      id: Schema.String,
      generation: Schema.String,
      observed_at: Schema.String,
      provider: Schema.Literals(["codex", "claude"]),
      reason: Schema.Literal("debit"),
    }),
  }),
);

// This consumer has no authority to reset the trip. A malformed alert cannot grant admission.
export function incidentMessage(raw: unknown, threadId: ThreadId, now: number) {
  const trip = Option.getOrUndefined(decode(raw));
  if (!trip) return;
  const incident = trip.incident;
  if (
    !/^[A-Za-z0-9._-]{1,128}$/u.test(incident.id) ||
    !trip.generation ||
    trip.generation !== incident.generation
  )
    return;
  const observed = Date.parse(incident.observed_at);
  if (!incident.observed_at.endsWith("Z") || !(observed > 0 && observed <= now)) return;
  const key = "switch-debit:" + incident.id;
  return {
    type: "message.dispatch",
    commandId: CommandId.make("server:" + key),
    messageId: MessageId.make("message:" + key),
    threadId,
    text:
      "Automatic provider switching is disabled. The " +
      incident.provider +
      " credit meter changed during exposure at " +
      DateTime.formatIso(DateTime.makeUnsafe(observed)) +
      ". Attribution is unknown. Reconcile outstanding work and funding before any manual reset.",
    attachments: [],
    dispatchMode: { type: "queue_after_active" },
    createdBy: "agent",
    creationSource: "server",
  } as const;
}

// Enable only on the server that owns Main. The hub's persistent incident is the outbox.
// Its stable ID and T3 command receipt cover duplicate polls and a lost dispatch response.
export const startIncidentReader = Effect.fn("SwitchIncident.start")(function* () {
  const env = yield* HostProcess.Environment;
  if (!env.T3_SWITCH_LOCAL_MAIN || !env.T3_SWITCH_SOURCE_ID) return;
  if (!env.T3_SWITCH_SOURCE_ID.trim() || !env.T3_SWITCH_LOCAL_MAIN.trim()) return;
  const source = UsageLimitSourceId.make(env.T3_SWITCH_SOURCE_ID.trim());
  const threadId = ThreadId.make(env.T3_SWITCH_LOCAL_MAIN.trim());
  const sources = Option.getOrUndefined(yield* Effect.serviceOption(UsageLimitSources));
  if (!sources) return yield* Effect.logWarning("Switch incident source unavailable");
  const threads = yield* ThreadManagementService;
  const store = yield* ProjectionStoreV2;
  const read = Effect.gen(function* () {
    const hub = yield* sources.hub(source);
    if (!hub) return yield* Effect.logWarning("Switch incident hub unavailable");
    const pick = yield* sources.nextPick(hub, { provider: "codex" });
    const raw = pick?.strictSwitch;
    const command = incidentMessage(raw, threadId, yield* Clock.currentTimeMillis);
    if (!command) {
      if (typeof raw === "object" && raw !== null && "tripped" in raw && raw.tripped === true)
        yield* Effect.logWarning("Switch trip lacks valid incident");
      return;
    }
    const accepted = () =>
      store
        .getMessagesById(threadId, [command.messageId])
        .pipe(Effect.map((rows) => rows.has(command.messageId)));
    if (yield* accepted()) return;
    yield* threads.dispatch(command);
    if (!(yield* accepted())) yield* Effect.logWarning("Switch incident acceptance unconfirmed");
  });
  yield* forkParked(
    read.pipe(
      Effect.timeout("15 seconds"),
      Effect.catchCause(() => Effect.logWarning("Switch incident read or delivery failed")),
      Effect.andThen(Effect.sleep("1 minute")),
      Effect.forever,
    ),
  );
});
