import {
  CommandId,
  MessageId,
  ThreadId,
  RunId,
  IDLE_COMPACTION_MESSAGE_PREFIX,
  IDLE_COMPACTION_TEXT,
  type UsageLimitSourceId,
} from "@t3tools/contracts";
import { instanceAccountHub } from "@t3tools/shared/usageLimits";
import * as Effect from "effect/Effect";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { UsageLimitSources } from "../usage/UsageLimitSources.ts";
import { makeCliproxyApi, type CliproxyHub } from "../usage/cliproxyApi.ts";
import { CommandReceiptStoreV2 } from "./CommandReceiptStore.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { IdleCompactionService } from "./IdleCompactionService.ts";
import { IDLE_COMPACTION_SEND_MARGIN_MS } from "./IdleCompaction.ts";
import { reminderGuard } from "./CompactReminderGuard.fork.ts";

const Reminder = Schema.Struct({
  id: Schema.NonEmptyString,
  thread_id: ThreadId,
  session: Schema.NonEmptyString,
  lane: Schema.Literal("main"),
  provider: Schema.Literal("claude"),
  kind: Schema.Literal("compact"),
  role: Schema.Literal("worker"),
  cache: Schema.Literal("warm"),
  account: Schema.NonEmptyString,
  safe_until: Schema.NonEmptyString,
  outcome: Schema.optional(Schema.Literal("queued")),
});
type Reminder = typeof Reminder.Type;
type Terminal = "refused" | "ineligible" | "completed";
const decode = Schema.decodeUnknownOption(Reminder);
const page = Schema.Struct({
  cursor: Schema.NonEmptyString,
  resync: Schema.Boolean,
  events: Schema.Array(
    Schema.Struct({ change: Schema.String, wait: Schema.optional(Schema.Unknown) }),
  ),
  waits: Schema.optional(Schema.NullOr(Schema.Array(Schema.Unknown))),
});
const lookup = Schema.Struct({ active: Schema.Boolean, wait: Schema.Unknown });
const ack = Schema.Struct({ changed: Schema.Boolean });
const sameReminder = (a: Reminder, b: Reminder) =>
  a.id === b.id &&
  a.thread_id === b.thread_id &&
  a.session === b.session &&
  a.lane === b.lane &&
  a.account === b.account;
const available = (r: Reminder, now: number) =>
  Date.parse(r.safe_until) - now >= IDLE_COMPACTION_SEND_MARGIN_MS;
const commandKey = (source: string, r: Reminder, kind: string) =>
  CommandId.make(
    ["server:compact-reminder", source, r.thread_id, r.session, r.lane, r.id, kind]
      .map(encodeURIComponent)
      .join(":"),
  );

// Integration starts one scoped consumer per enabled hub after the two-period proof.
// There is deliberately no default subscription or change to native synchronous routing.
export const makeReminderClient = Effect.gen(function* () {
  const api = yield* makeCliproxyApi;
  const sources = yield* UsageLimitSources;
  const providers = yield* ProviderRegistry;
  const store = yield* ProjectionStoreV2;
  const receipts = yield* CommandReceiptStoreV2;
  const idle = (yield* IdleCompactionService).reminder;
  const check = Effect.fn("CompactReminder.check")(function* (
    source: UsageLimitSourceId,
    hub: CliproxyHub,
    hint: Reminder,
  ) {
    if (!idle) return;
    const threadId = hint.thread_id;
    const current = Effect.gen(function* () {
      const reply = yield* api
        .reminderWait(hub, hint.id)
        .pipe(Effect.flatMap(Schema.decodeUnknownEffect(lookup)));
      const r = Option.getOrUndefined(decode(reply.wait));
      if (
        reply.active &&
        r &&
        sameReminder(hint, r) &&
        Date.parse(r.safe_until) > (yield* Clock.currentTimeMillis)
      )
        return r;
    });
    const r = yield* current;
    if (!r) return;
    const owned = Effect.gen(function* () {
      const config = yield* sources.hub(source);
      if (config?.url !== hub.url || config.managementKey !== hub.managementKey) return false;
      const thread = yield* store.getThread(threadId);
      if (!thread.activeProviderThreadId) return false;
      const provider = (yield* providers.getProviders).find(
        (p) => p.instanceId === thread.providerInstanceId,
      );
      if (
        provider?.driver !== "claudeAgent" ||
        instanceAccountHub(provider, yield* sources.current)?.id !== source
      )
        return false;
      const records = yield* store.getThreadRecords(threadId, ["providerThreads"], {
        providerThreadIds: [thread.activeProviderThreadId],
      });
      const active = records.providerThreads.find(
        (p) => p.id === records.thread.activeProviderThreadId,
      );
      return (
        active?.driver === "claudeAgent" &&
        active.providerInstanceId === provider.instanceId &&
        active.nativeThreadRef?.nativeId === r.session
      );
    });
    const put = (outcome: Terminal | "queued") =>
      api
        .reminderOutcome(hub, {
          id: r.id,
          thread_id: threadId,
          session: r.session,
          lane: r.lane,
          outcome,
        })
        .pipe(
          Effect.flatMap(Schema.decodeUnknownEffect(ack)),
          Effect.map((a) => a.changed),
        );
    const read = (kind: string) =>
      receipts.getByCommandId(commandKey(source, r, kind)).pipe(Effect.map(Option.getOrUndefined));
    const record = Effect.fnUntraced(function* (kind: string, value: string) {
      return yield* receipts.insertIfAbsent({
        commandId: commandKey(source, r, kind),
        threadId,
        commandType: value,
        status: "accepted",
        acceptedAt: yield* DateTime.now,
        resultSequence: 0,
        error: null,
      });
    });
    const terminal = yield* read("terminal");
    if (terminal) {
      const value = terminal.commandType;
      if (
        terminal.threadId === threadId &&
        (value === "refused" || value === "completed" || value === "ineligible")
      )
        yield* put(value);
      return;
    }
    const finish = Effect.fnUntraced(function* (outcome: Terminal) {
      if (yield* record("terminal", outcome)) yield* put(outcome);
    });
    const binding = yield* read("binding");
    if (binding && binding.threadId !== threadId) return;
    const eligible = Effect.gen(function* () {
      if (!(yield* owned)) return null;
      const thread = yield* store.getThread(threadId);
      if (thread.accountChoice || thread.routerCoordinator) return null;
      return yield* idle.evaluate(threadId);
    });
    if (r.outcome === "queued") {
      // An interrupted claim is ambiguous. Only evidence of the exact automatic
      // message can settle it. Otherwise let the router expire it without replay.
      if (!binding || !binding.commandType.startsWith("compact:")) return;
      const original = RunId.make(binding.commandType.slice("compact:".length));
      const messageId = MessageId.make(IDLE_COMPACTION_MESSAGE_PREFIX + threadId + ":" + original);
      const message = (yield* store.getMessagesById(threadId, [messageId])).get(messageId);
      if (
        !message?.runId ||
        message.text !== IDLE_COMPACTION_TEXT ||
        message.creationSource !== "server" ||
        message.idleCompaction !== "beforeCacheExpires" ||
        DateTime.toEpochMillis(message.createdAt) < DateTime.toEpochMillis(binding.acceptedAt)
      )
        return;
      const run = yield* store.getRun(threadId, message.runId);
      const previous = yield* store.getRun(threadId, original);
      if (
        !run ||
        run.userMessageId !== messageId ||
        !previous?.providerThreadId ||
        run.providerThreadId !== previous.providerThreadId ||
        !run.completedAt
      )
        return;
      // A completed Claude run can still contain a failed /compact.
      const { turnItems } = yield* store.getThreadRecords(threadId, ["turnItems"], {
        turnItemRunIds: [run.id],
        turnItemTypes: ["compaction"],
      });
      const compacted =
        run.status === "completed" &&
        turnItems.some(
          (item) =>
            item.runId === run.id && item.type === "compaction" && item.status === "completed",
        );
      yield* finish(compacted ? "completed" : "refused");
      return;
    }
    if (!(yield* owned)) return;
    const runId = yield* eligible;
    if (!runId || !available(r, yield* Clock.currentTimeMillis)) return yield* finish("ineligible");
    if (binding && binding.commandType !== "compact:" + runId) return yield* finish("ineligible");
    if (!binding && !(yield* record("binding", "compact:" + runId))) return;
    if (!(yield* put("queued"))) return;
    const guard = Effect.gen(function* () {
      const live = yield* current;
      return (
        live?.outcome === "queued" &&
        (yield* eligible) === runId &&
        available(live, yield* Clock.currentTimeMillis)
      );
    }).pipe(
      Effect.timeout("3 seconds"),
      Effect.orElseSucceed(() => false),
    );
    if (!(yield* guard)) return yield* finish("refused");
    const result = yield* idle
      .dispatch(threadId, runId)
      .pipe(Effect.provideService(reminderGuard, guard), Effect.result);
    const receipt = Option.getOrUndefined(
      yield* receipts.getByCommandId(
        CommandId.make("server:idle-compact:" + threadId + ":" + runId),
      ),
    );
    if (receipt?.status === "rejected") return yield* finish("refused");
    if (result._tag === "Success" && receipt?.status === "accepted") {
      const messageId = MessageId.make(IDLE_COMPACTION_MESSAGE_PREFIX + threadId + ":" + runId);
      if (!(yield* store.getMessagesById(threadId, [messageId])).has(messageId))
        yield* finish("refused");
    }
  });
  const subscribe = Effect.fn("CompactReminder.subscribe")(function* (source: UsageLimitSourceId) {
    const pending = new Map<string, Reminder>();
    let cursor: string | undefined;
    let previousUrl: string | undefined;
    while (true) {
      const hub = yield* sources.hub(source);
      if (!hub) return;
      if (previousUrl !== hub.url) {
        pending.clear();
        cursor = undefined;
        previousUrl = hub.url;
      }
      const result = yield* api
        .reminderEvents(hub, cursor)
        .pipe(Effect.flatMap(Schema.decodeUnknownEffect(page)), Effect.result);
      if (result._tag === "Failure") {
        cursor = undefined;
        yield* Effect.sleep("30 seconds");
        continue;
      }
      const data = result.success;
      if (data.resync) pending.clear();
      // The outer event ID is a cursor. Only the nested wait ID names the generation.
      const events = data.resync
        ? (data.waits ?? []).map((wait) => ({ wait, change: "start" }))
        : data.events;
      for (const event of events) {
        const reminder = Option.getOrUndefined(decode(event.wait));
        if (!reminder) continue;
        if (event.change === "end" || event.change === "fail") pending.delete(reminder.id);
        else pending.set(reminder.id, reminder);
      }
      const now = yield* Clock.currentTimeMillis;
      for (const [id, r] of pending) {
        if (!(Date.parse(r.safe_until) > now)) {
          pending.delete(id);
          continue;
        }
        yield* check(source, hub, r).pipe(Effect.ignore);
      }
      if (cursor === data.cursor) yield* Effect.sleep("1 second");
      cursor = data.cursor;
    }
  });
  return { check, subscribe };
});
