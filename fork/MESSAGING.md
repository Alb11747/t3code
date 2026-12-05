# Inter-thread messaging

How this fork delivers messages, automatic reports, and turn notices between agent threads. Sends to and from a linked environment follow the same rules as local sends, so callers do not need environment-specific logic.

Numeric size and timing budgets live in [ReportInboxBatch.fork.ts](../apps/server/src/orchestration-v2/ReportInboxBatch.fork.ts) (introduced with the notice-fold change) and [turnNotices.fork.ts](../apps/server/src/orchestration-v2/turnNotices.fork.ts) rather than here, so this spec does not drift from the implementation.

## Delivery tiers

Every message enters one of three tiers, plus `restart` outside ordering:

- **Now (`auto`, `steer`, and non-FYI notices, including `reportOn: "turn"` and `"settle"`):** Mid-turn, T3 steers a Now message into the running turn immediately on Codex or at the next steer boundary on Claude; if the turn no longer accepts steers or the thread is idle, it starts the next turn ahead of any queued work. Multiple waiting Now messages (human or agent) share that next turn in send order so urgent follow-ups do not wait behind a backlog. A Now message that cannot share a turn (slash command, skill mention, attachments, fresh context, or output schema) runs in its own Now turn in send order and is never demoted to Queue.
- **Queue (`queue`):** Each queued message runs in its own turn, in send order, after Now work. Queued messages are never batched together or folded into another turn so callers requesting separate turns get isolated execution.
- **Passive (`priority: "fyi"` and `reportTo` completion notices in the default `reportOn: "fyi"` mode):** Passive items never wake an idle thread. They ride into a running turn at the next steer boundary, or into the next turn of any kind, avoiding quota spend on low-priority status updates.
- **`restart`:** Interrupts the current turn and starts its own turn immediately, carrying earlier passive items first like any delivery, giving callers an explicit escape hatch when in-flight work must be abandoned. Waiting Now and Queue items keep their order after it, and `restart` does not bypass internal prerequisite orderings.

`steer` behaves like `auto` with one difference: where only interrupt-restart steering is available, `steer` interrupts and restarts the running turn to deliver the message, while `auto` waits as Now ahead of the queue, so only a sender that explicitly asked to steer interrupts in-flight work. On an idle thread both start a turn instead of failing, and neither is ever demoted to Queue. Human messages follow the mode chosen in the composer (`steer` enters Now, `queue` enters Queue). Senders that want their own turn use `queue`, keeping send-mode intent unambiguous.

## Ordering and passive-first delivery

- **Internal prerequisites first:** Internal prerequisite orderings (such as compaction before an account move, or recovery) come before all tiers, Now and `restart` included, to protect state invariants. Messages sent during compaction stay in Now and run ahead of Queue afterward. Native maintenance commands that send no chat prompt leave passive input for the next delivery.
- **Send order within each tier:** Within Now, Queue, and Passive, messages arrive in the order they were sent so cause and effect stay intact.
- **Passive first, prompts last:** Every delivery (steer, new turn, queued turn, or `restart`) first carries all passive items that arrived before it, followed by the delivery's own Now or queued messages ("context first, then the prompts in send order"). A sender's later message never overtakes its own earlier FYI, and the message that starts the turn appears last when it was sent last, whether a human or an agent sent it.
- **Urgent notices:** Structured failure, stop, and question/request notices are Now-tier: they always wake the thread and may share a Now turn with other waiting Now messages, but are never folded into a per-thread passive entry or deferred as passive, keeping each notice its own visible item. A free-text FYI stays passive even if its prose asks a question, keeping routing deterministic on structured fields rather than text heuristics.
- **Queue reorder (`t3_thread_queue`):** Reordering works only within the Queue tier; cross-tier moves are rejected with an error telling the agent to remove the message and resend it with the desired mode, preserving tier guarantees.

## Delivery guarantees

- **Exactly once or visibly undelivered:** Each message is delivered exactly once or is visibly recorded as not delivered, including across restarts, preventing silent drops and duplicate side effects.
- **Hold on uncertainty:** An uncertain delivery is held visibly for inspection rather than retried blindly, and does not block later messages—the simplest safe handling of a rare case.
- **Accurate receipts:** The sender's receipt states the actual outcome—`steered`, `started`, `queued`, `inbox` (passive send parked until the recipient's next turn), or `held`—so callers do not have to guess delivery state. A mid-turn Now send on Claude or Codex reports `queued` with “Pending Now delivery” while awaiting provider acknowledgement.

## Combined per-thread passive entries

All passive items from one sending thread in a delivery—with or without `reportTo`—merge into a single entry containing that thread's finished-turn reports and FYIs in chronological order. Within the passive section, the combined entry is placed at the position of its newest item so recent activity stays closest to the prompts. Non-FYI agent messages remain their own items at their send positions. Chat shows a single delivered FYI as a full message and larger deliveries as an expandable updates group. The delivery has one timestamp, and each item shows when it was sent relative to delivery.

Each combined entry renders agent-readable text in this order, bounded by the budgets in [ReportInboxBatch.fork.ts](../apps/server/src/orchestration-v2/ReportInboxBatch.fork.ts):

1. **Header line:** Turn count, FYI count, and time span for an entry with turn reports. An FYI-only entry names the sender and FYI count.
2. **Earlier entries as previews:** Each older turn shows a prompt line (`←`) and an answer line (`→`) using Markdown-block-aware previews from both ends with a named-skipped-headings marker, preserving structure while bounding context size.
3. **Newest entries in full:** Included verbatim up to the budget so the latest state needs no extra read.
4. **Read pointer:** Instructions to read the full turns with `t3_thread_read` when earlier content was trimmed.

FYIs are always included in full and never trimmed; turns shrink around them because explicit agent-authored updates carry intent that truncation would lose. T3 refuses an individual FYI if its text and delivery framing exceed the input limit. If even the FYIs exceed the per-delivery hard maximum, the batch splits oldest first, filling each delivery up to that maximum rather than dropping content: mid-turn chunks enter at successive steer boundaries, a triggering Now or Queue message rides in the last chunk after all earlier passive items (its waiting work justifies the extra turns), and overflow with no triggering message stays passive until the next delivery.

## Turn notices

T3 adds at most one combined notice block to the newest user message that starts a new turn—never to a mid-turn steer—holding the context notice and the usage notice across all accounts. Nothing is ever placed in the cached prefix, preserving prompt-cache reuse.

Each notice has its own trigger, using named constants in [turnNotices.fork.ts](../apps/server/src/orchestration-v2/turnNotices.fork.ts):

- **Context notice:** Shown on the first turn, after a compaction or restart, when usage grows by at least `CONTEXT_NOTICE_MIN_GROWTH_FRACTION` of the compaction threshold, or when usage is at or over the threshold, keeping agents aware of context pressure without repeating unchanged counts.
- **Usage notice:** Shown on the first turn, after a compaction or restart, immediately on an account exhaustion, recovery, or reset, or when an account moves by at least `USAGE_NOTICE_MIN_DELTA_PCT` and at least `USAGE_NOTICE_MIN_INTERVAL_MS` has elapsed since the last usage notice, surfacing quota shifts without adding steady-state noise.
