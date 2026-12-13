# T3 Code fork product rules

These requirements apply across supported clients, MCP, schedules and linked environments. They take precedence over current behavior. The [fork backlog](https://github.com/Alb11747/t3code/labels/fork-backlog) tracks gaps and undecided proposals. Each rule heading is its stable ID.

## Messaging and delivery

### fyi-wake

FYIs stay in the inbox, outside Queue. Arrival never starts, steers or interrupts a turn. The next eligible prompt includes all pending FYIs. Only an expired explicit deadline on an unread FYI may wake the thread. Due FYIs share one wake after any active turn or hold ends. Consumption cancels the deadline, even in a race with the timer. No duplicate delivery or empty wake occurs.

Due FYIs take priority over idle compaction before a warm Claude cache expires. A timed flush to an idle cold Claude conversation at or above 200k tokens compacts first unless idle compaction is disabled for that provider or thread. Each lead FYI permits at most one such compaction. Settled owners stay settled.

### fyi-completion

Unread FYIs alone never keep a child working, a parent waiting or a settlement report pending. The parent receives one completion with the unread count when nonzero. The messages remain unread in the child's inbox without a separate reporting wake. [#119](https://github.com/Alb11747/t3code/issues/119)

### steer-delivery

A steer never becomes an ordinary queued turn. Pending steers remain distinct in receipts and clients through startup, holds, reconnects and compaction. Delivery occurs exactly once at the first safe opportunity ahead of Queue and background completion notices, without bypassing holds or requiring manual promotion. Impossible steers receive an explicit rejection with a reason.

If the target turn ends first, the steer joins a new active turn or starts the next one. MCP Auto and Steer can start an eligible idle thread. Auto uses native steering where supported and otherwise stays pending ahead of Queue. With Claude tool-boundary delivery, steers wait for the next safe boundary. Only a person's explicit Send now interrupts immediately. [#120](https://github.com/Alb11747/t3code/issues/120)

### queue-order

Explicit Queue stays separate from the active turn, including during steering. Order survives holds, restarts and model or provider switches except for user reordering, promotion or cancellation. Queued human and scheduled prompts each get their own turn. Compatible agent reports may share a turn with original bodies, senders and history intact. Linked forwarding preserves sender and delivery intent.

### completion-binding

Delivery, wakes and routing require a verified, authorized destination. A child or reporter result reaches its authorized owner once. A switch requires proof of succession within the same thread. Thread identity alone is insufficient, especially across a clear, fresh context or ownership change. Compaction alone never completes a delegated task.

Inconsistent bindings are logged. Unresolved deliveries remain visible with a reason and an owner alert. Binding changes trigger reassessment without releasing unrelated holds or replaying acknowledged results. [#121](https://github.com/Alb11747/t3code/issues/121)

## Lifecycle, status and scheduling

### work-status

Individual and grouped views distinguish running, queued, held, stalled and finished work. A reporting relationship alone never counts as work. A wait lasts through the continuation, required descendants and tracked background work, then clears. Held server compactions remain visible with controls. Pending deliveries show their reason. [#122](https://github.com/Alb11747/t3code/issues/122)

### restart-delivery

Interrupted agents remain visible after a crash or restart. Safe work resumes automatically. Otherwise the owner receives an alert or the thread shows an error. Ordinary undelivered queued messages resume in order. Stop, usage, provider failure, failed compaction, delegated follow-up and uncertain provider acceptance holds remain in force.

Batched FYIs stay with a verified continuation of the same prompt. Declined recovery or uncertain delivery leaves unconfirmed messages available for inspection without loss or automatic replay. Outstanding deadlines survive restart. Only startup losses within five minutes count together. Exhausted recovery warns the thread and parent. [#124](https://github.com/Alb11747/t3code/issues/124)

### scheduled-outcome

The current check and reason are separate from the last dispatched turn. A skip starts no model turn, changes no historical result or run count and inherits no failure. Recurring checks continue recording state and next run time while earlier work is queued. Script errors, timeouts and invalid model or option choices prevent dispatch. [#123](https://github.com/Alb11747/t3code/issues/123)

### question-waits

Claude questions have configurable minimum and maximum waits (defaults 5 and 60 minutes). Both are capped one minute before prompt-cache expiry. An already expired cache leaves only the configured maximum. Agent-created threads, delegates, subagents, workflow steps and threads with a reporting owner have a 10-minute ceiling.

Delivered human input ends the wait immediately. Agent or system input ends it after the minimum. Queued human input and paused queue items wait for turn end. The question remains answerable after timeout.

## Context, compaction and prompt cache

### context-handoff

The executing provider and model reflect actual execution, including proxy substitutions, independently of future selections. Committed handoffs never appear pending. Switches preserve queued input, permissions and provider credential boundaries. Failures are visible without lost or duplicate continuations.

### compaction-notice

Advisory thresholds inform without forcing compaction. Unavailable usage is unknown, never zero by default. Prerequisites survive restart. A continuation starts at most once. Automatic dispatch and agent promotion require successful prerequisite compaction. A person's explicit Send now can release a message from pending or failed compaction.

At or above 200k tokens on cold Claude, agent sends require an explicit compact or keep choice. Automatic server wakes on those idle conversations compact first unless idle compaction is disabled for the provider or thread.

### prompt-cache-reuse

Warm context survives account moves, teardown, resume, compaction, waits and restarts wherever reusable. Live prefixes, runtime instructions and MCP tool lists stay stable and ordered. Live settings changes never rebuild providers or interrupt turns.

Warm idle Claude sessions stay open except when available memory falls below the configured threshold. Starting sessions never close for reclamation. Idle compaction requires a warm account and an enabled waiting, open or settled tier. It occurs before expiry and preserves settlement. Long foreground Claude children continue in the background in time for the parent to retain its cache.

## Routing, quota and waits

### routing-and-funding

Explicit account waits, plan-only funding and run-scoped grants retain their scope across retries, recovery and switches. Provider or session changes grant no spending permission. Temporary deferral, capacity pressure and throttling remain distinct from exhaustion and permanent failure. Capacity changes never revive settled work.

Agent-started work carries Worker, delegated work Delegate and coordinator work Coordinator in place of both. Coordinator work is exempt from worker limits. A role mark alone does not prove the router applied it. Steers and replies preserve classification. Continuations inherit it.

### codex-credit-limits

T3 Code, CodexResets and CLIProxyQuotaRouter share thresholds. Plan-only exhaustion requires a fresh backend `rate_limit_reached` for the window or a credit drop across fresh readings of the same account, plan and full window, at most two minutes apart with resets within 60 seconds. A 100% bar alone is insufficient.

A drain remains latched until the anchored reset or a fresh verified reading requested after detection for the same account, known plan and window kind shows below 100% with reset no earlier than the anchor minus 60 seconds. Credit-enabled runs still respect backend limits and exhausted paid fallback. Banked reset claims apply only to the weekly window.

### account-choice

T3 owns each thread's account and wait preference. Changes increase its version. Repeating the same choice changes nothing. The newest version applies even before a running provider sees it. Automatic has no account preference. Moving a conversation off the account that owns its thinking requires explicit consent to drop that thinking.

### cache-waits

Warm turns can move or stall, never enter a cold hold. Stalls retain cache with hourly refreshes and warn that moving rewrites context cold. Cold turns can be held, never stalled. Holds receive no refreshes and may offer account switching. A waiting turn whose cache cools becomes held. All surfaces use these terms consistently. Neither implies exhaustion.

### wait-reports

A parent or reporting owner receives one notice per wait start or change of account or wait kind only if the wait persists for the hold delay (default 15 minutes), regardless of notification mode. Ending a wait cancels undelivered notices even across linked environments. Unchanged checks, release-time changes, reset jitter under a minute and reason or flag changes stay silent.

## Settings and updates

### agent-settings

Agents can edit fork settings through MCP and service methods except user-only settings. These include secrets, credentials, tokens, authentication, pairing, commands and binaries, permissions, runtime ceilings, spending switches, remote access, deletion, retention, hiding, auto-settle, aliases and anything widening agent or remote access. Any change, replacement or deletion of a protected setting invalidates the whole patch. Agents may inspect protected settings only where no secret is exposed.

### update-privileges

The desktop app and server each retain their own privilege level across updates. On Windows, an elevated process restarts elevated and a non-elevated process restarts non-elevated, regardless of installer or updater privileges.
