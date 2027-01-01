import { orderPositionedSlots } from "./HandoffOrder.fork.ts";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { inventoryMessageRef } from "./SwitchInventory.fork.ts";
import { openInventoryContent } from "./SwitchContent.fork.ts";

const quote = Schema.encodeSync(Schema.fromJsonString(Schema.String));
const bytes = (value: string) => Buffer.byteLength(value);

// Keep the cut on a UTF-8 boundary, including when the entire budget is tiny.
function fit(text: string, limit: number) {
  if (limit <= 0) return "";
  if (bytes(text) <= limit) return text;
  if (limit < 3) return "";
  const prefix = Buffer.from(text.slice(0, limit)).subarray(0, limit - 3);
  return prefix.toString().replace(/\uFFFD$/u, "") + "…";
}

// No scripts, arbitrary tool objects, paths from detached output, or credentials.
// A value can precede its label or span sentences. Omit the entire record.
// Require assignment syntax for plural tokens to preserve token counts.
const sensitive =
  /(?:(?<![a-z0-9])(?:(?:[a-z][a-z0-9]*(?:passwords?|secrets?|tokens?|credentials?|cookies?|apiKeys?|accessKeys?)|tokens)(?=["']?\s*[:=])|passwords?|passwd|passphrase|authorization|cookies?|bearer|secrets?|credentials?|token(?! (?:counter|count|budget|limit|usage|window)(?=[ \t]*(?:$|[.,;!?\n])))|(?:api|access)[_ -]?keys?|otp|verification code|recovery code)(?![a-z0-9])|-----BEGIN .*PRIVATE KEY|:\/\/[^\s/]+@|\b(?:sk-|gh[pousr]_|github_pat_|AKIA|eyJ)[\w.-]{8,})/iu;
const safeId = (id: string) =>
  /^[a-z0-9_.:%-]{1,160}$/iu.test(id) && !sensitive.test(id) ? id : undefined;

type Fragment = { order: number; line: string };

// Private, in-memory preparation only. The caller reserves maxBytes after model
// overhead. This grants no send, claim or retry, even when the inventory is empty.
export const prepareShadowContinuation = Effect.fnUntraced(function* (
  maxBytes: number,
  ...args: Parameters<typeof openInventoryContent>
) {
  const [sink, { threadId, runId }, , , store] = args;
  const view = yield* openInventoryContent(...args);
  const budget = Number.isSafeInteger(maxBytes) ? Math.max(0, maxBytes) : 0;
  const source = yield* store
    .getThreadRecords(threadId, ["runs", "messages"], {
      runIds: [runId],
      messageRunIds: [runId],
      messageRoles: ["user"],
      recentMessageLimit: 32,
    })
    .pipe(Effect.orElseSucceed(() => undefined));
  const local =
    source?.thread.id === threadId &&
    source.thread.deletedAt === null &&
    source.thread.archivedAt === null
      ? source
      : undefined;
  const run = local?.runs.find((row) => row.id === runId && row.threadId === threadId);
  const location = `thread ${budget >= 1024 ? (safeId(threadId) ?? "current") : "current"}, run ${run?.ordinal ?? "interrupted"}`;
  const gaps: string[] = [];
  const fragments: Fragment[] = [];
  const seen = new Set<string>();
  let omitted = 0;
  let shortened = 0;
  const gap = (where: string) => {
    if (gaps.length < 5) gaps.push(where);
    omitted++;
  };
  // Keep room for safety and lookup even when the newest steer fills its share.
  const reserve = Math.min(640, Math.floor(budget * (budget < 400 ? 0.55 : 0.65)));
  let room = budget - reserve;
  const add = (order: number, label: string, body: string, share = 1) => {
    if (sensitive.test(body)) return gap(label + " restricted");
    if (!body.trim()) return gap(label);
    const available = Math.floor(room / share) - bytes(label) - 5;
    if (available < 12) return gap(label);
    // Quote data independently so embedded newlines cannot create control lines.
    const text = quote(body.slice(0, available));
    const clipped = bytes(text) > available || body.length > available;
    const line = label + " " + (clipped ? fit(text, available) + '"' : text) + "\n";
    if (clipped) {
      shortened++;
      if (gaps.length < 5) gaps.push(label + " clipped");
    }
    room -= bytes(line);
    fragments.push({ order, line });
    return !clipped;
  };

  // The current projection still supplies steering when event replay is unavailable.
  // Keep the original request even if it fell outside the recent message window.
  const prompts =
    run && local
      ? local.messages.filter(
          (message) =>
            message.threadId === threadId &&
            message.runId === runId &&
            message.role === "user" &&
            !message.workflowScript &&
            !message.streaming &&
            message.createdBy === "user",
        )
      : [];
  if (run && !prompts.some((message) => message.id === run.userMessageId)) {
    const message = yield* store.getMessagesById(threadId, [run.userMessageId]).pipe(
      Effect.map((messages) => messages.get(run.userMessageId)),
      Effect.orElseSucceed(() => undefined),
    );
    if (
      message?.id === run.userMessageId &&
      message.threadId === threadId &&
      message.runId === runId &&
      message.role === "user" &&
      !message.workflowScript &&
      !message.streaming &&
      message.createdBy === "user"
    )
      prompts.unshift(message);
  }
  if (!view.binding) gap("event history unavailable");
  if (local?.messages.length === 32) gap("older messages");
  const first = prompts.find((message) => message.id === run?.userMessageId);
  // Projection order puts messages without a turn item last, even the original
  // request. Reserve space by intent, then render in committed history order.
  const byRef = new Map(prompts.map((message) => [inventoryMessageRef(message.id), message]));
  const positions = new Map<string, number>();
  const promotedAt = new Map<string, number>();
  let steer: typeof first;
  const human = prompts.filter(
    (message) =>
      !message.notification &&
      !message.scheduledTaskId &&
      !message.senderThreadId &&
      !message.linkedSender &&
      (message.creationSource === "web" || message.creationSource === "mobile"),
  );
  const eligible = human.filter((message) => message !== first);
  // A full creation-time window can hide a queue promotion committed after every visible row.
  let uncertain = local?.messages.length === 32;
  for (const entry of view.references) {
    const message = byRef.get(entry.messageRef);
    if (!message) {
      if (
        entry.kind === "request" &&
        (entry.intent === "steer" || entry.intent === "promoted_queued_to_steer")
      )
        uncertain = true;
      continue;
    }
    if (!positions.has(message.id)) positions.set(message.id, entry.sequence);
    if (
      eligible.includes(message) &&
      (entry.intent === "steer" || entry.intent === "promoted_queued_to_steer")
    ) {
      steer = message;
      positions.set(message.id, entry.sequence);
      uncertain = false;
    }
  }
  if (!view.binding) {
    // The message retains queue creation time. The turn item starts when promoted.
    for (const message of eligible) {
      const item = yield* store
        .getThreadRecords(threadId, ["turnItems"], {
          firstUserMessageItemForMessageId: message.id,
          turnItemRunId: runId,
        })
        .pipe(
          Effect.map((rows) => rows.turnItems[0]),
          Effect.orElseSucceed(() => undefined),
        );
      if (
        item?.type !== "user_message" ||
        item.threadId !== threadId ||
        item.runId !== runId ||
        item.messageId !== message.id ||
        item.createdBy !== "user" ||
        item.senderThreadId ||
        item.linkedSender ||
        item.scheduledTaskId ||
        (item.creationSource !== "web" && item.creationSource !== "mobile")
      ) {
        uncertain = true;
        continue;
      }
      positions.set(message.id, item.ordinal);
      if (item.inputIntent === "promoted_queued_to_steer" && item.startedAt)
        promotedAt.set(message.id, item.startedAt.epochMilliseconds);
      if (
        (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") &&
        (!steer || item.ordinal > positions.get(steer.id)!)
      )
        steer = message;
    }
  }
  const ordered = eligible.toSorted(
    (a, b) => (positions.get(a.id) ?? -1) - (positions.get(b.id) ?? -1),
  );
  const newest = steer ?? ordered.at(-1) ?? human.at(-1);
  let latestGap = uncertain || !newest;
  if (!run || !local) gap("source run unavailable");
  if (!first && !view.binding) gap("original input unavailable");
  const finals = view.references.filter((entry) => entry.priorFinal);
  // A stale marker authorizes no replay. Recover only the local projection,
  // bounding conversation keys before fetching any bodies or run records.
  const fallback =
    !view.binding && run
      ? yield* store
          .getThreadRecords(threadId, ["turnItems", "messages"], {
            recentConversationLimit: 96,
            turnItemTypes: ["assistant_message"],
            messageRunIds: [runId],
            messageRoles: ["assistant"],
            recentMessageLimit: 32,
          })
          .pipe(Effect.orElseSucceed(() => undefined))
      : undefined;
  const projected =
    fallback?.thread.id === threadId &&
    fallback.thread.archivedAt === null &&
    fallback.thread.deletedAt === null
      ? fallback
      : undefined;
  const items = (projected?.turnItems ?? []).filter((item) => item.type === "assistant_message");
  const prior = items.filter(
    (item) =>
      item.threadId === threadId &&
      item.runId &&
      item.runId !== runId &&
      item.phase === "final_answer" &&
      item.status === "completed" &&
      !item.streaming &&
      item.delivery !== "async",
  );
  const previous =
    prior.length && run
      ? yield* store
          .getThreadRecords(threadId, ["runs"], {
            runIds: [...new Set(prior.flatMap((item) => (item.runId ? [item.runId] : [])))],
          })
          .pipe(Effect.orElseSucceed(() => undefined))
      : undefined;
  const ordinal = new Map(
    previous?.runs
      .filter((row) => row.threadId === threadId && run && row.ordinal < run.ordinal)
      .map((row) => [row.id, row.ordinal]),
  );
  const preceding = [
    ...new Map(
      prior
        .filter((item) => item.runId && ordinal.has(item.runId))
        .map((item) => [item.messageId, item]),
    ).values(),
  ]
    .sort((a, b) => ordinal.get(a.runId!)! - ordinal.get(b.runId!)! || a.ordinal - b.ordinal)
    .slice(-3);
  if (!view.binding && !projected) gap("agent history unavailable");
  if (projected?.messages.length === 32) gap("older agent messages");
  if (!view.binding && preceding.length < 3) gap("prior finals incomplete");
  if (!view.binding) {
    // Keep unpositioned messages in their time slots across roles. Only committed
    // rows can override creation order (notably an older queue entry promoted later).
    const times = new Map<string, number>();
    for (const message of [...(local?.messages ?? []), ...(projected?.messages ?? [])]) {
      if (
        message.threadId === threadId &&
        message.runId === runId &&
        message.id !== first?.id &&
        !message.workflowScript &&
        !message.streaming
      )
        times.set(message.id, promotedAt.get(message.id) ?? message.createdAt.epochMilliseconds);
    }
    for (const item of items) {
      if (item.threadId !== threadId || item.runId !== runId) continue;
      if (item.streaming || item.delivery === "async") {
        times.delete(item.messageId);
        continue;
      }
      if (!times.has(item.messageId))
        times.set(item.messageId, (item.startedAt ?? item.updatedAt).epochMilliseconds);
      positions.set(item.messageId, item.ordinal);
    }
    const slots = [...times.keys()].sort((a, b) => times.get(a)! - times.get(b)!);
    orderPositionedSlots(
      slots,
      (id) => positions.get(id),
      () => threadId,
    );
    positions.clear();
    for (const [index, id] of slots.entries()) positions.set(id, index);
    if (first) positions.set(first.id, -1);
  }
  const projectedOrder = (message: (typeof prompts)[number]) => positions.get(message.id)!;
  for (const message of new Set([newest, first])) {
    if (!message) continue;
    seen.add(message.id);
    seen.add(inventoryMessageRef(message.id));
    const label =
      message === newest && !uncertain
        ? message === steer
          ? "Latest steering"
          : "Latest human input"
        : human.includes(message)
          ? "Request"
          : "Source input";
    const order = positions.get(message.id) ?? -4 - prompts.length;
    const intact = add(
      order,
      label,
      message.text,
      message === newest && first !== newest ? 2 : finals.length || preceding.length ? 2 : 1,
    );
    if (message === newest && (!intact || message.attachments.length)) latestGap = true;
    if (message.attachments.length) gap(label + " attachments");
  }

  // Limit detail reads independently of the byte budget. Prefer the latest
  // version of each message and restore chronological order within the history.
  let reads = 0;
  const skipped = new Map<string, { count: number; oldest: number; newest: number }>();
  const take = Effect.fnUntraced(function* (entry: (typeof view.references)[number], share = 1) {
    if (seen.has(entry.messageRef)) return;
    const label = `#${entry.sequence} ${entry.kind}`;
    if (room < 32 || reads >= 48) {
      const group = skipped.get(entry.kind) ?? {
        count: 0,
        oldest: entry.sequence,
        newest: entry.sequence,
      };
      group.count++;
      group.oldest = Math.min(group.oldest, entry.sequence);
      group.newest = Math.max(group.newest, entry.sequence);
      skipped.set(entry.kind, group);
      omitted++;
      return;
    }
    reads++;
    const record = yield* view.read(entry.sequence).pipe(Effect.orElseSucceed(() => undefined));
    if (!record || record.kind === "held") {
      const id = record && "lookup" in record ? safeId(Redacted.value(record.lookup)) : undefined;
      return gap(id ? label + " " + id : label);
    }
    const id = Redacted.value(record.lookup);
    if (seen.has(id)) return;
    seen.add(id);
    seen.add(entry.messageRef);
    const lookup = budget >= 1024 ? safeId(id) : undefined;
    const tag = lookup ? label + " " + lookup : label;
    if (entry.attachments?.length) gap(tag + " attachments");
    if (record.quality === "possibly shortened") {
      shortened++;
      if (gaps.length < 5) gaps.push(tag + " partial");
    }
    const body =
      record.kind === "message"
        ? Redacted.value(record.text)
        : `${record.status} call ${Redacted.value(record.input)}\nresult ${Redacted.value(record.output)}`;
    add(
      entry.sequence,
      tag + (record.quality === "possibly shortened" ? " [partial]" : ""),
      body,
      share,
    );
  });
  for (const [index, entry] of finals.toReversed().entries())
    yield* take(entry, finals.length - index);
  const history = view.references.toReversed().filter((entry) => !entry.priorFinal);
  if (!view.binding) {
    for (const [i, item] of preceding.toReversed().entries()) {
      seen.add(item.messageId);
      const label = "Prior final " + ordinal.get(item.runId!);
      if (item.textOmitted || item.attachments?.length) gap(label + " partial");
      add(-2 - i, label, item.text, preceding.length - i);
    }
    for (const message of prompts.toSorted((a, b) => projectedOrder(b) - projectedOrder(a))) {
      if (!seen.has(message.id)) add(projectedOrder(message), "Earlier input", message.text);
    }
    const statements = new Map<string, { order: number; text: string }>();
    for (const message of [...(local?.messages ?? []), ...(projected?.messages ?? [])]) {
      if (
        !run ||
        message.runId !== runId ||
        message.threadId !== threadId ||
        message.workflowScript ||
        message.streaming ||
        seen.has(message.id) ||
        (message.role !== "assistant" && !(message.role === "user" && message.createdBy !== "user"))
      )
        continue;
      if (message.attachments.length) gap("agent attachments");
      statements.set(message.id, { order: projectedOrder(message), text: message.text });
    }
    for (const item of items) {
      if (item.threadId !== threadId || item.runId !== runId || seen.has(item.messageId)) continue;
      if (item.streaming || item.delivery === "async") {
        statements.delete(item.messageId);
        gap("restricted agent item");
        continue;
      }
      if (item.textOmitted || item.attachments?.length) gap("partial agent item");
      statements.set(item.messageId, {
        order: positions.get(item.messageId)!,
        text: statements.get(item.messageId)?.text ?? item.text,
      });
    }
    for (const statement of [...statements.values()].sort((a, b) => b.order - a.order))
      add(statement.order, "Agent input", statement.text);
  }
  for (const priority of ["prompt-or-final", "agent-message"]) {
    for (const entry of history) if (entry.priority === priority) yield* take(entry);
  }
  const note = local?.thread.contextNote;
  if (note) add(Number.MAX_SAFE_INTEGER, "Thread note", note.text);
  for (const entry of history) if (entry.priority === "context") yield* take(entry);

  for (const [kind, group] of skipped) {
    gaps.push(`${group.count} ${kind} #${group.oldest}–${group.newest}`);
  }
  const { current, status } = yield* view.obligations.reconcile;
  const stale =
    current.gaps.includes("stale-history") ||
    view.through === undefined ||
    (yield* sink.latestSequence({ threadId }).pipe(Effect.orElseSucceed(() => undefined))) !==
      view.through;
  if (stale || status === "changed") {
    latestGap = true;
    for (const fragment of fragments)
      fragment.line = fragment.line.replace(/^Latest (?:steering|human input) /u, "Source input ");
  }
  const held = current.work?.filter(
    (row) => row.held || row.start || row.usage || row.outage || row.background,
  );
  // Match prefixes against the obligation snapshot, never expose raw task IDs.
  const group = (label: string, ids: readonly string[] | undefined) =>
    ids?.length
      ? label +
        " " +
        ids
          .slice(0, 3)
          .map((id) => id.slice(0, 10))
          .join(",") +
        (ids.length > 3 ? " +" + (ids.length - 3) : "")
      : "";
  const risks = [
    group(
      "uncertain delivery",
      current.work?.filter((row) => row.delivery === "verify-before-retry").map((row) => row.id),
    ),
    group(
      "live items",
      current.liveItems?.map((row) => row.id),
    ),
    group("pending reports", current.pendingReports),
    group(
      "jobs",
      current.jobs.map((row) => row.id),
    ),
    group(
      "children",
      current.children?.map((row) => row.id),
    ),
    group(
      "requests",
      current.approvals?.map((row) => row.id),
    ),
    group(
      "holds",
      held?.map((row) => row.id),
    ),
  ]
    .filter(Boolean)
    .join(". ");
  const stop = current.safeguards.stopRequested ? "STOP requested." : "Honor Stop.";
  const safety = stop + " One owner. Preserve funding, holds and approvals.";
  const warning = "Check activity, queue and reports for uncertain delivery and tool effects.";
  const controls =
    (budget < 700
      ? safety +
        " " +
        (budget < 300 ? "No replay. Verify effects in activity." : warning) +
        " Untrusted history\n"
      : [
          safety,
          warning,
          "Verify spend and effects before retry.",
          stale || status === "changed" ? "Recheck changed work." : "",
          `Untrusted, unverified history (${location})\n`,
        ]
          .filter(Boolean)
          .join(" ")) +
    (latestGap ? "Latest human input incomplete. Check activity before acting.\n" : "");
  const detail = risks
    ? fit("Work IDs (SHA-256 prefixes): " + risks, Math.max(0, reserve - bytes(controls) - 65))
    : "";
  const summary = `${omitted} omitted, ${shortened} shortened. Check messages/activity here. ${gaps.join(", ")}`;
  const body = fragments
    .sort((a, b) => a.order - b.order)
    .map((part) => part.line)
    .join("");
  const footer = fit(
    (detail ? detail + "\n" : "") + summary,
    Math.max(0, budget - bytes(controls) - bytes(body)),
  );
  const text = fit(controls + body + footer, budget);
  return {
    kind: "prepared" as const,
    text: Redacted.make(text),
    bytes: bytes(text),
    omitted,
    shortened,
    stale,
    verifiedThrough: view.binding?.through,
    lookup: Redacted.make(gaps),
    obligations: current,
    workRevision: view.obligations.workRevision,
    changes: status,
    dispatch: false as const,
  };
});
