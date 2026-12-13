# T3 Code fork product rules

These requirements apply across supported clients, MCP, schedules and linked environments. They take precedence over current behavior. The [fork backlog](https://github.com/Alb11747/t3code/labels/fork-backlog) tracks gaps and undecided proposals. Each rule heading is its stable ID.

## Messaging and delivery

### fyi-wake

FYIs stay in the inbox, outside Queue. Arrival never starts, steers or interrupts a turn. The next eligible prompt includes all pending FYIs. Only an expired explicit deadline on an unread FYI may wake the thread. Due FYIs share one wake after any active turn or hold ends. Consumption cancels the deadline, even in a race with the timer. No duplicate delivery or empty wake occurs.

Due FYIs take priority over idle compaction before a warm Claude cache expires. A timed flush to an idle cold Claude conversation at or above 200k tokens compacts first unless idle compaction is disabled for that provider or thread. Each lead FYI permits one attempt at most. Settled owners stay settled.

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

### thread-addressing

Exact IDs, including deleted targets, take precedence. Links retain their environment. Encoded IDs, unique prefixes of at least eight hex digits and owned task handles resolve only within their authorized scope. Ambiguity requires clarification. Fuzzy matches are hints only.

Aliases resolve to one visible target per send or scheduled occurrence. Accepted retries retain that target across alias changes.

### start-receipts

A launch, delegation or send that starts work reports the exact run's acceptance, hold and expected release, failure or unconfirmed start. A receipt never proves a message was read. Early holds preserve later completion delivery. Agent Send now targets one queued user message on an idle thread and respects funding, setup, archive and compaction guards.

## Ownership and delegation

### reporting-owner

A thread can bind, change or clear one authorized local or linked owner. Self-reporting, cycles and delegated recipients are invalid. Local bindings survive a reporter's mode reduction. Peer delivery remains within both reporter and link permissions. Delegates start without an inherited reporting owner.

Default `fyi` puts ordinary results in the inbox and wakes on settlement or interruption. `settle` reports when no work is ready, `turn` after each turn and `never` retains lineage without ordinary reports. Hold and stall rules still apply. A reporting relationship creates no delegated task.

### owner-attention

Notifying owners receive actionable questions, approvals and sign-in requests immediately. Failures use a timed FYI (default one minute) or the next tool boundary for a busy local owner. Notices are unique per run or request across retries and restarts. Answered requests and superseded notices disappear. Linked reports retain sender identity through outages. Blocked, inactive or unconfirmed reporting is visible with a reason.

An authorized owner may answer questions. Command, file and permission decisions require full access. Auto-mode children may message their verified direct parent without gaining broader access.

### delegation-wakes

Local `every_turn` reports finished turns except while explicitly awaited work runs. Inherited `settled` combines successful follow-ups into one wake after descendants and background work finish. Interim results remain readable. Failures, questions and direct messages need not wait for settlement. Linked children do not inherit this policy.

Local held prompts produce one owner notice unless the receipt already disclosed the hold. Cancellation before delivery reports unread status. Only the latest undelivered successful follow-up may wake the parent after cancellation. Earlier results remain inspectable. Awaited Codex commands cease to count on completion, unmark or session cleanup.

### delegation-scope

Authorized hooks, scripts and CLI callers can delegate under a named parent within their permission ceiling without starting a parent turn. The parent owns the result. Native fork requests require the last completed boundary, source model and applicable account binding. A summary is never an implicit fallback.

Cross-project children belong to the selected project. Shared work uses its root and isolated work defaults to its repositories' default branches. Project removal cannot orphan running children or start queued descendants. Linked follow-ups share one open wait per destination thread, follow the newest accepted run even with reordered receipts and retain accepted model options. Neither a link nor a project change widens permissions. Numeric Tailscale addresses remain usable for linking without treating arbitrary LAN addresses as trusted.

### lineage

Thread views expose the reporting owner, reachable reporters, inactive bindings, pending inbox count and oldest age where available. Grouping preserves visible pins, attention and hidden reporters' urgency. Direct and nested running counts are distinct. Linked child results retain their child identity.

## Lifecycle, status and scheduling

### work-status

Individual and grouped views distinguish running, queued, held, stalled and finished work. A reporting relationship alone never counts as work. A wait lasts through the continuation, required descendants and tracked background work, then clears. Held server compactions remain visible with controls. Pending deliveries show their reason. [#122](https://github.com/Alb11747/t3code/issues/122)

### restart-delivery

Interrupted agents remain visible after a crash or restart. Safe work resumes automatically. Otherwise the owner receives an alert or the thread shows an error. Ordinary undelivered queued messages resume in order. Stop, usage, provider failure, failed compaction, delegated follow-up and uncertain provider acceptance holds remain in force.

Batched FYIs stay with a verified continuation of the same prompt. Declined recovery or uncertain delivery leaves unconfirmed messages available for inspection without loss or automatic replay. Outstanding deadlines survive restart. Only startup losses within five minutes count together. Exhausted recovery warns the thread and parent. [#124](https://github.com/Alb11747/t3code/issues/124)

### settlement

Per-thread auto-settle follows global settings, never settles automatically or settles on successful completion even when global rules are off. Agents may change this thread override. Failure, Stop, pending requests, background work, snoozes and pins prevent automatic settlement. Manual reopening lasts through the next turn.

### reset-snooze

A reset snooze follows the account last used and the chosen window. An unavailable explicit window fails without substitution. Without a specified window the latest blocking reset wins, otherwise the next reset. Manual snooze remains independent of automatic recovery.

### issue-watches

A GitHub issue watch survives turn completion and counts as awaited work. Another account's comment or issue closure wakes the owner. Closure, unwatch, Stop, explicit settlement, archive or deletion ends the watch. Eight consecutive read failures or ten consecutive wakes end it with a final notice. Forks and children never inherit watches.

### schedule-target

Fixed-time schedules honor the chosen IANA zone. New schedules default to server time. Omission on edit preserves the zone and clearing restores server time. Projectless retries reuse the same per-thread scratch folder. Moving a webhook changes future delivery without changing its URL or signing secret.

### schedule-selection

New threads use the task's validated model and options. Bound tasks default to the destination thread's model. Omitted settings survive edits, including fresh-session and check-script choices. Clearing a task model restores the project default. A new task without an explicit model inherits the caller's selection.

Opted-in schedules and webhooks follow newer releases in the same family on the chosen instance, including the bound thread when applicable. A retired selection may fall back to the newest listed family member. No family match leaves the saved choice intact. Unsupported effort falls back to the model default.

### scheduled-outcome

Scheduled, manual and webhook runs honor the same preflight check. It sees provider, quota, thread and trigger context, retains state across checks and may skip, adjust the prompt or next run, or override the model for one dispatch. Missing hub data remains visibly unavailable. A bound check may override session freshness for one run. Fresh sessions skip scheduled compaction. New threads ignore both overrides. Script changes require full access in default mode.

The current check and reason are separate from the last dispatched turn. A skip starts no model turn, changes no historical result or run count and inherits no failure. Recurring checks continue recording state and next run time while earlier work is queued. Script errors, timeouts and invalid model or option choices prevent dispatch. [#123](https://github.com/Alb11747/t3code/issues/123)

### question-waits

Claude questions have configurable minimum and maximum waits (defaults 5 and 60 minutes). Both are capped one minute before prompt-cache expiry. An already expired cache leaves only the configured maximum. Agent-created threads, delegates, subagents, workflow steps and threads with a reporting owner have a 10-minute ceiling.

Delivered human input ends the wait immediately. Agent or system input ends it after the minimum. Queued human input and paused queue items wait for turn end. The question remains answerable after timeout.

## Context, compaction and prompt cache

### model-selection

Family names select the newest eligible unmarked model. An explicit provider wins. Otherwise eligible caller and default instances take precedence. Linked choices use the destination catalog. Ambiguous models never imply a provider. Receipts expose the resolved selection. Threads and projects retain concrete models. Unbound family schedules follow new releases unless disabled.

### compact-and-send

Explicit Compact and send links one prerequisite to the immediately following message on a supported existing conversation. Both wait behind active work. MCP self-compaction with a continuation follows the active turn. Other targets must be idle. An incompatible pending request, handoff, fresh session or multi-model send precludes the action. A backlog cap counts pending steers, queued turns and held messages at acceptance and deferred start.

Failure holds the dependent message. Scheduled compaction is independent. Automatic cold wakes still run after failed preparation unless a hold prevents dispatch.

### compaction-policy

Thread overrides take precedence over project driver defaults, then provider model settings. Unset values follow changes next turn. Native context limits remain independent. Notices distinguish last measured context from the advisory threshold and refresh after compaction.

Idle thresholds reflect model cost and likelihood of reuse. Eligibility respects tier, snooze and provider settings. Never also disables one-off idle compaction. Planned downtime preparation prioritizes eligible caches expiring soonest within its budget, reports unfinished work and preserves normal timers.

### conversation-forks

A completed compaction marker becomes forkable after its run settles. Automatic compaction includes the rest of that turn. Native forks require an exact persisted boundary. Inherited history remains pageable through long turns.

### context-handoff

The executing provider and model reflect actual execution, including proxy substitutions, independently of future selections. Committed handoffs never appear pending. Switches preserve queued input, permissions and separate provider credentials. Failures are visible without lost or duplicate continuations.

### compaction-notice

Advisory thresholds inform without forcing compaction. Unavailable usage is unknown, never zero by default. Prerequisites survive restart. A continuation starts at most once. Automatic dispatch and agent promotion require successful prerequisite compaction. A person's explicit Send now can release a message from pending or failed compaction.

At or above 200k tokens on cold Claude, agent sends require an explicit compact or keep choice. Ordinary server notices and delegated wakes on those idle conversations compact first unless idle compaction is disabled for the provider or thread.

### prompt-cache-reuse

Warm context survives account moves, teardown, resume, compaction, waits and restarts wherever reusable. Live prefixes, runtime instructions and MCP tool lists stay stable and ordered. Live settings changes never rebuild providers or interrupt turns.

Warm idle Claude sessions stay open except when available memory falls below the configured threshold. Starting sessions never close for reclamation. Idle compaction requires a warm account and an enabled waiting, open or settled tier. It occurs before expiry and preserves settlement. Long foreground Claude children continue in the background in time for the parent to retain its cache.

## Routing, quota and waits

### routing-and-funding

Explicit account waits, plan-only funding and run-scoped grants retain their scope across retries, recovery and switches. Provider or session changes grant no spending permission. Temporary deferral, capacity pressure and throttling remain distinct from exhaustion and permanent failure. Capacity changes never revive settled work.

Agent-started work carries Worker, delegated work Delegate and coordinator work Coordinator in place of both. Coordinator work is exempt from worker limits. Marks alone do not prove router enforcement. Steers and replies preserve classification. Continuations inherit it.

### quota-recovery

Codex defaults to subscription quota. Permission to grant credits alone changes no funding. A single-run grant covers native children sharing that session and expires with the run. Pausing new work leaves in-flight requests intact. Banked reset redemption requires user opt-in. Reset redemption and subscription end-date edits are local only. Expected resets alone never confirm availability.

Known exhaustion and held input survive missing usage data and restarts. Verified availability, early reset or an effective policy or grant change permits reassessment. Return-error mode disables automatic recovery and automatic reset snoozing.

### provider-recovery

Transient retries preserve run ownership, session and input without replaying the prompt or duplicating active children. Confirmed Codex capacity waits continue until progress or Stop. Other temporary Codex retries expire after 24 hours without progress. A catalog gap retains recently listed Codex choices for 24 hours. Status timeouts preserve cached choices and warn without blocking known targets.

Claude outage recovery excludes delegates, settled threads and pending requests. Explicit thinking-prefix recovery applies only to the failed attempt in the same conversation without resending the prompt. Withdrawn approvals close. Unattended full-access Codex command approvals exclude execution and network policy amendments.

### usage-visibility

Pooled limits weight accounts by plan for each window and show pace and next refill. Native and hub readings of one account count once. Account details retain known Codex credits and valid Claude subscription ends across partial reads. An earlier subscription end caps the displayed reset. Valid read times expose staleness. Missing or future times convey no freshness.

Shared usage views prioritize Codex, Claude and Antigravity, with one active Antigravity source. Supported manual refreshes respect source limits and require full access in default mode for agents. Hub credentials stay private. Routing changes identify account switches once and show the assigned account's reset. An unenforceable explicit wait fails before dispatch.

### codex-credit-limits

T3 Code, CodexResets and CLIProxyQuotaRouter share thresholds. Plan-only exhaustion requires a fresh backend `rate_limit_reached` for the window or a credit drop across fresh readings of the same account, plan and full window, at most two minutes apart with resets within 60 seconds. A 100% bar alone is insufficient.

A drain remains latched until the anchored reset or a fresh verified reading requested after detection for the same account, known plan and window kind shows below 100% with reset no earlier than the anchor minus 60 seconds. Credit-enabled runs still respect backend limits and exhausted paid fallback. Banked reset claims apply only to the weekly window.

### account-choice

T3 owns each thread's account and wait preference. Changes increase its version. Repeating the same choice changes nothing. The newest version applies even before a running provider sees it. Automatic has no account preference. Moving a conversation off the account that owns its thinking requires explicit consent to drop that thinking.

### cache-waits

Warm turns can move or stall, never enter a cold hold. Stalls retain cache with hourly refreshes and warn that moving rewrites context cold. Cold turns can be held, never stalled. Holds receive no refreshes and may offer account switching. A waiting turn whose cache cools becomes held. All surfaces use these terms consistently. Neither implies exhaustion.

### wait-reports

A parent or reporting owner receives one notice per wait start or change of account or wait kind only if the wait persists for the hold delay (default 15 minutes), regardless of notification mode. Ending a wait cancels undelivered notices even across linked environments. Unchanged checks, release-time changes, reset jitter under a minute and reason or flag changes stay silent.

## Workspace and history

### thread-history

Thread notes supplement or explicitly replace opening reference reads without changing history or provider input. Author and text search spans selected threads, projects or all accessible history, including archived and delegated work. Time-bounded results are resumable even after an empty page with more matches. Final answers remain visible outside progress folds.

### workspace-ownership

Folder lookup distinguishes exact, descendant and ancestor use across projects, tracked roots, tasks and worktrees. Each thread appears once at its closest match. Archived use still counts and deleted use alone does not bind a path. Background auto-pull is limited to projects with a live, unarchived thread updated in the last 24 hours or watching a pull request.

### client-continuity

Projectless shortcuts prefer the last manually selected connected machine supporting scratch work. Navigation preserves in-flight image sends and their destination. Explicit file opens show fresh contents. Chat downloads respect connection read permissions. Effort and speed shortcuts honor supported options and existing bindings.

### prompt-suggestions

Free Codex prediction requires ChatGPT sign-in and completed direct human turns in root threads. It excludes agent messages, automated wakes, schedules and delegations, respects attachment safeguards and never falls back to quota-consuming sampling.

### data-isolation

Development runs never use the live data home or resume copied live work. Archived settled tool output remains identifiable and byte-for-byte restorable. Machine-readable results and unfinished commands stay intact. Database repair keeps temporary copies beside the database.

### diagnostics

Connection traces identify clients. Startup stalls, delayed handoffs, repeated failures and slow database operations remain diagnosable across log rotation. Routine tracing and history reads stay bounded. Windows Claude queries release their process tree before replacement.

## Settings and updates

### agent-settings

Agents can edit fork settings through MCP and service methods except user-only settings. These include secrets, credentials, tokens, authentication, pairing, commands and binaries, permissions, runtime ceilings, spending switches, remote access, deletion, retention, hiding, global auto-settle, aliases and anything widening agent or remote access. Any change, replacement or deletion of a protected setting invalidates the whole patch. Agents may inspect protected settings only where no secret is exposed.

### windows-tray

With close-to-tray enabled, closing the main window hides it without stopping agents or the server. The tray restores the window or quits the app. Hidden startup survives updates and restarts until reopening. Explicit Quit still exits.

### release-continuity

Fork Nightly versions retain their upstream base and fork revision. Updates never roll back the feed or silently exchange fork and upstream builds. Release links follow the configured source. Notes distinguish upstream changes from new or revised fork patches since the previous release.

The separate Android fork preserves app data and signing identity across verified APK updates. Upstream over-the-air updates never replace it. Installation remains a user choice.

### update-privileges

The desktop app and server each retain their own privilege level across updates. On Windows, an elevated process restarts elevated and a non-elevated process restarts non-elevated, regardless of installer or updater privileges.
