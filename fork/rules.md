# T3 Code fork product rules

This file states how the T3 Code fork should behave across the UI, MCP, scheduled tasks and linked environments wherever an operation is supported. Where the implementation disagrees with a rule here, this file wins and the difference is a bug or pending work tracked in the [fork backlog](https://github.com/Alb11747/t3code/labels/fork-backlog). Keep speculative proposals in the backlog until decided, and keep contributor and release procedures in [AGENTS.md](AGENTS.md) and [README.md](README.md).

Each rule has a stable kebab-case heading ID (such as [`fyi-wake`](#fyi-wake)). Refer to rules and name regression tests by heading ID rather than by position.

## Messaging and delivery

### fyi-wake

An FYI never starts, steers or interrupts a turn on arrival. Pending FYIs stay in the agent inbox, stay out of ordinary queue controls and queue lists, and join the next eligible prompt. Only an explicit delivery timeout may wake a thread for an unread FYI, and only after that timeout expires. Coalesce due wakes into one turn, include all other pending FYIs, and respect active holds and running turns by deferring the flush until the turn or hold ends. A normal turn that consumes the FYI disarms its timeout, and a timer racing that turn must not cause a second delivery or an empty wake.

If timed FYIs are already due on a warm Claude thread whose prompt cache is about to expire, flushing them before expiry takes precedence over idle compaction. When a timed-FYI flush targets an idle cold Claude conversation at or above 200K tokens, it runs on-return compaction first (at most once per lead FYI, keeping a settled owner settled) unless idle compaction is turned off for the provider or thread.

### fyi-completion

Unread FYIs alone never keep a child working or its parent waiting, and never hold back a settlement report. Deliver the child's result once, including the unread FYI count in that same completion report whenever the count is nonzero. Keep the unread messages in the child's inbox. Reporting the count neither consumes them nor triggers a separate wake. Tracked in [#119](https://github.com/Alb11747/t3code/issues/119).

### steer-delivery

A steer must never convert into an ordinary queued turn. During startup, a hold, a reconnect or compaction, retain it as pending steering and deliver it exactly once at the first safe opportunity ahead of ordinary queued work and background completion notices. Never bypass a hold or require manual promotion. A steer whose target turn ended before delivery stays pending and starts the next turn ahead of queued messages, or joins a turn that started meanwhile. Auto sends use native steering when supported and otherwise wait as pending ahead of explicit Queue.

On Claude with tool-boundary delivery, pending steers wait for the next safe tool boundary rather than interrupting running tools, and only a person's explicit Send now interrupts immediately. MCP Auto and Steer may start an eligible idle thread directly. Explicitly reject a steer that cannot be honored and explain why. Pending steers must remain distinguishable from Queue in receipts and clients. Tracked in [#120](https://github.com/Alb11747/t3code/issues/120).

### queue-order

Explicit Queue waits for its own turn. Preserve queue order across holds, restarts and provider or model switches unless the user reorders, promotes or cancels an item. A steer must not pull ordinary queued messages into the active turn. Human prompts and scheduled prompts keep their own turns when queued, while compatible queued agent reports may batch into one turn as long as each report keeps its original body, sender and source history. Preserve sender identity and delivery intent when forwarding messages between linked environments.

### completion-binding

Deliver a child or reporter result once to its authorized parent or reporting owner. Verify the destination and its authorization before delivering, waking or routing. A provider switch may redirect delivery only to a verified successor in the same thread. Never infer authorization from the thread ID alone, and never cross a clear, fresh context or owner boundary without proof. A compaction turn is not a delegated task's answer and must not emit a completion report.

Log inconsistent bindings, show any unresolved or held delivery on the thread with its reason, and alert its owner. Recheck when the binding changes without releasing unrelated holds or replaying acknowledged results. Tracked in [#121](https://github.com/Alb11747/t3code/issues/121).

## Lifecycle, status and scheduling

### work-status

Distinguish running, queued, held, stalled and finished work in both individual views and grouped counts. A reporting relationship alone is never active work. Once a continuation and its required descendants and tracked background work finish, clear the corresponding wait. A child whose turn ended while tracked background work or descendants still run must not read as finished. Keep held server compactions visible with their controls and label them held. Every pending delivery needs its own visible reason. Tracked in [#122](https://github.com/Alb11747/t3code/issues/122).

### restart-delivery

Keep every interrupted agent visible after a crash or restart. Resume automatically when safe, alert its owner or surface the interrupted thread with an explicit error. Ordinary undelivered queued messages resume on their own in order after a routine restart, while explicit holds (Stop, usage limits, provider failures and failed compaction), delegated follow-ups and starts the provider may already have accepted keep their holds.

Keep batched FYIs with a verified continuation of the same prompt. If recovery declines or delivery is uncertain, retain unconfirmed messages for inspection without silently dropping or resending them. Restore outstanding delivery deadlines (such as timed-FYI timers and idle-compaction checks) on startup. Count repeated startup losses only within a five-minute window so unrelated earlier crashes do not exhaust recovery, and surface a warning on the thread and to its parent if automatic recovery stops. Tracked in [#124](https://github.com/Alb11747/t3code/issues/124).

### scheduled-outcome

Report the current check and its reason separately from the last dispatched turn. A skip starts no model turn, leaves historical results and run counts intact and never inherits an earlier failure. Recurring check scripts keep running and recording their state and next run time while an earlier occurrence is queued. A check script error, timeout or invalid model or option choice fails closed without dispatching a turn. Tracked in [#123](https://github.com/Alb11747/t3code/issues/123).

### question-waits

A Claude interactive question never holds a turn open indefinitely. Wait at least the configured minimum (default 5 minutes) and at most the configured maximum (default 60 minutes), capped one minute before the session's prompt cache expires so the next request still reads the cache. A shorter cache window lowers the minimum to that cap, and a cache that expired before the question appeared leaves only the configured maximum. Agent-run threads (agent-created, delegated, subagents, workflow steps or threads bound to a reporting owner) cap their wait at 10 minutes.

A person's delivered message ends the wait immediately, while an agent or system message ends it once the minimum wait has passed. A person's queued message and any message held in a paused queue still wait for the turn to end. After timing out, leave the question card open so a later message can answer it.

## Context, compaction and prompt cache

### context-handoff

Show the actual executing provider and model separately from any future selection. When a proxy alias serves a different model than requested, report the executed model accurately. Do not label an already committed handoff as pending. Preserve queued input, permissions and provider-specific credential boundaries across a switch. A failed switch must make the outcome visible without silently losing or duplicating the continuation.

### compaction-notice

An advisory compaction threshold informs the agent. Crossing it alone must not force compaction. Show unavailable context usage as unknown rather than zero. When a continuation depends on compaction, preserve that dependency across restart and never start the continuation twice. Automatic dispatch and agent promotions wait for prerequisite compaction to succeed, while a person's explicit Send now may release a queued message from a pending or failed prerequisite compaction.

Agent sends to a cold Claude conversation at or above 200K tokens require an explicit context policy choosing either compaction or keeping full history. Automatic server wakes onto such an idle conversation compact first unless idle compaction is set to Never for the provider or thread.

### prompt-cache-reuse

Preserve prompt-cache reuse in live or warm sessions across account moves, mid-session prefix and tool-list changes, teardown, resume, compaction, waits near cache expiry and restarts that drop routing. Do not mutate or reorder live session prefixes, runtime instructions or MCP tool lists mid-session, and apply live-read provider settings without rebuilding running provider instances.

Keep idle Claude sessions open while their cache is warm unless available memory falls below the configured pressure threshold, and never release a session while a turn is starting. Automatic idle compaction runs only on a warm account before cache expiry, respects per-tier switches (waiting, open and settled) and keeps settled threads settled. Move long-running foreground Claude subagents to the background shortly before the parent's prompt cache expires so the parent can keep its cache warm. See the [prompt-cache checklist](README.md#prompt-cache-hit-rate) for affected surfaces.

## Routing, quota and waits

### routing-and-funding

Respect explicit account waits, plan-only funding and run-scoped credit grants across retries, recovery and provider switches. A change of provider or session grants no new spending permission. A role mark alone does not prove the router applied that role. Distinguish temporary admission deferrals and transient capacity or throttling errors from quota exhaustion and permanent provider failures. Mark agent-started work as Worker, delegated runs as Delegate and coordinator threads as Coordinator (which replaces Worker and Delegate so coordinators are not held by worker limits). Steers and replies never reclassify a run, and continuations inherit the class of the run they continue. A capacity change must never revive settled work.

### codex-credit-limits

Keep Codex credit-check and usage-limit thresholds identical across T3 Code, CodexResets and the CLIProxyQuotaRouter plugin. Plan-only Codex is out only when credits drop between fresh readings of the same account, plan and full window (readings at most two minutes apart with reset times within 60 seconds) or when a backend `rate_limit_reached` error is fresh for its window. A detected drain stays latched until the anchored reset or until a fresh verified reading requested after detection for the same account, known plan and window kind shows below 100% with a reset no earlier than the anchor minus 60 seconds.

Runs allowed to spend credits still honor active backend rate limits and exhausted paid fallback. A bare 100% usage bar alone never puts Codex out. CodexResets claims banked resets on the weekly window only.

### account-choice

T3 Code owns a thread's router account choice and gives every change a higher version. Every request carries the thread ID and session ID. A thread set to a specific account also sends that account, whether it waits or falls back, and the choice version. Omitting the account header means Automatic. To apply a change before a running provider process picks up new headers, T3 sends the router a temporary override with the thread ID, session ID, choice and version.

The router stores overrides in a file and follows whichever of the request header and the override has the newer version, renewing the override for 7 days each time an older header arrives so it lapses automatically once headers catch up. Setting a thread to the account and wait policy it already uses is idempotent and changes nothing. Moving a conversation with account-bound thinking off its owning account requires explicit consent to drop that thinking.

### cache-waits

Never hold a turn whose prompt cache is warm, and never stall a turn whose prompt cache is cold. A stalled turn waits while hourly keep-warm requests keep its cache alive, and every surface calls it stalled. A held turn waits with no keep-warm refreshes and is never called stalled. Neither word means an account ran out. A held warm cache expires into a full cold rewrite, and keep-warm on a cold cache spends quota for nothing. A warm turn on an account with no quota left can only move or wait, and once its cache goes cold it becomes held. Warm stalls warn against moving because a move rewrites the cache cold, while cold holds may offer switching accounts.

### wait-reports

Report a hold or stall to the thread's parent or reporting owner only when it is still in place after 15 minutes (the default hold delay of timed FYIs) and only once per start or per change of account or wait kind, regardless of notification mode. Cancel undelivered notices when the wait ends, including on linked peers. An unchanged router re-check sends nothing, and release-time updates, reset jitter under a minute, or reason and flag changes stay silent. Repeating notices on routine re-checks would otherwise wake owners with unnecessary full-context turns. Aligns with the router's `wait-reports` rule in `CLIProxyQuotaRouter` `docs/rules.md`.

## Settings and updates

### agent-settings

Make fork settings editable by agents through T3 tools and server service methods rather than only through `settings.json` or the Settings UI. Keep user-only any setting that widens what agents or remote clients can do or exposes secrets, including credentials, secrets and tokens, auth and pairing, commands and binaries T3 runs, permissions and runtime-mode ceilings, spending switches, remote access, data deletion and retention, thread hiding or auto-settle rules, and thread aliases. Reject the whole agent patch if any part changes, replaces or deletes a user-only setting, while allowing read-only inspection where no secret is exposed. Apply live-read provider configuration changes without rebuilding running provider instances or interrupting active turns.

### update-privileges

Both the desktop app and the server must each retain their original privilege level across updates, including administrator elevation. On Windows, an app or server running as administrator must restart elevated, and a non-elevated app or server must restart non-elevated, regardless of whether the installer or updater itself ran elevated. Verify both elevated and non-elevated cases against the actual relaunched processes.
