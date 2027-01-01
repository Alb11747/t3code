# T3 Code fork product rules

These guarantees apply across supported clients, tools, schedules and linked environments. They take precedence over current behavior. Each rule has a stable ID. [Features](features.md) describe capabilities and defaults.

## Delivery

### fyi-wake

FYI arrival never starts, steers or interrupts a turn. Only an unread FYI with an explicit deadline may wake the thread, when the deadline expires or shortly before a warm Claude cache does. Due FYIs share one wake after any active turn or hold ends. Consumption cancels the deadline, even in a race with the timer. No duplicate delivery or empty wake occurs.

Delivery before a warm Claude cache expires, even well ahead of the deadline, takes priority over idle compaction. Settled owners stay settled.

### fyi-completion

Unread FYIs alone never keep a child working, a parent waiting or a settlement report pending. The parent receives one completion with the unread count when nonzero. The messages remain unread in the child's inbox without a separate reporting wake.

### prompt-senders

When a prompt carries more than one message, each names its sender, including the user's own. A user message alone in its prompt stays exactly as sent. A label never credits the user with text they may not have written, so an agent's answer to a question or an automatic continue, which T3 Code stores as the user's, and a queued message an agent edited stay unlabelled. A message that opens with a command, a skill mention or text shaped like one (`/path`, `$20k`) also keeps no label, because providers read those from the start of the text.

### queue-origin

Queue reads name who each message is from. `user` means text a person typed in the thread's environment that no agent has edited, and it cannot be regained by promotion, a declined steer or a later edit. Anything unclear, including a reply from an older linked server, never counts as the user's. The sender's thread is named as in thread reads, a linked environment's sender thread never.

### fyi-history

The recipient's ordinary message history shows each standalone direct agent FYI once it is attached to a run, under that run, with its local sender. The entry says only that the FYI was attached to the run, never that the agent received or read it. FYIs coalesced into a reporting thread's report stay inside that report. A pending, restored or uncertain FYI appears only in the inbox count. History adds no linked environment's sender thread ID.

### fyi-boundary

A busy Claude root agent may receive pending direct agent FYIs with tool results it is already returning. This adds no model request, prompt, steer, wake or interrupt, and native subagents never receive them. Reports, hold notices, completions, schedules and FYIs that do not fit wait for the next eligible prompt or their deadline. A claimed FYI stays unconfirmed until its text is returned and is recorded as attached only if the text and revision still match the handoff. Proven non-delivery restores it with its place and deadline only while it still matches. An uncertain handoff stays visible as unconfirmed, is never replayed automatically and does not hold back other deadlines.

### steer-delivery

A steer never becomes an ordinary queued turn. Pending steers remain distinct in receipts and clients through startup, holds, reconnects and compaction. Delivery occurs exactly once at the first safe opportunity ahead of Queue and background completion notices, without bypassing holds or requiring manual promotion. Impossible steers receive an explicit rejection with a reason. If the target turn ends first, the steer joins a new active turn or starts the next one. With Claude tool-boundary delivery, only a person’s explicit Send now interrupts immediately.

### queue-order

Explicit Queue stays separate from the active turn, including during steering. Order survives holds, restarts and model or provider switches except for user reordering, promotion or cancellation. A message sent as an explicit restart starts before every message already waiting. Queued human and scheduled prompts each get their own turn. Compatible agent reports may share a turn with original bodies, senders and history intact. Linked forwarding preserves sender and delivery intent.

### thread-addressing

Exact IDs, including deleted targets, take precedence. Links retain their environment. Encoded IDs, unique prefixes of at least eight hex digits and owned task handles resolve only within their authorized scope. Ambiguity requires clarification. Fuzzy matches are hints only. Accepted retries retain the original destination across alias changes.

### completion-binding

Delivery, wakes and routing require a verified, authorized destination. A child or reporter result reaches its authorized owner once. A follow-up that joins or shares another follow-up's turn settles with that turn and the work it started, never with an earlier turn's answer. Such a turn sends one notice that names every task, and separate ones only to another conversation or for another task that a delegated parent works for. Results held until the child settles also go out in one notice, in the order the child finished them. If they do not all fit, the newest is shown in full first. Interrupting just the parent turn that sent the last follow-up does not drop it. A Stop on the parent thread still drops every open result. A steer sent while a delegated thread runs a scheduled prompt or a monitor update starts the next turn. An owner's exact-run cancel never stops a turn that also carries someone else's follow-up. A switch requires proof of succession within the same thread. Thread identity alone is insufficient, especially across a clear, fresh context or ownership change. After a clear, the thread's current conversation is told once that the task ended and how to read it, never what it returned. Compaction alone never completes a delegated task. Inconsistent bindings are logged. Unresolved deliveries remain visible with a reason and an owner alert. Binding changes trigger reassessment without releasing unrelated holds or replaying acknowledged results.

A start receipt never proves a message was read. Early holds preserve later completion delivery.

## Ownership and recovery

### reporting-owner

Self-reporting, cycles and delegated recipients are invalid. Launch validates owners before creating any thread and binds them before the first turn. Accepted retries keep their original binding. Local bindings survive a reporter's mode reduction. Peer delivery remains within both reporter and link permissions. Delegates start without an inherited reporting owner. Even silent reporting bindings remain subject to hold and stall notices. A reporting relationship creates no delegated task.

Settling a reporter never wakes its owner. The notice waits in the inbox and leaves a settled owner settled. Results that a `settle` or `turn` binding reports, failures, requests, holds, interruptions and messages the reporter sends keep their own wakes.

Notices are unique per run or request across retries and restarts. Answered requests and superseded notices disappear. Linked reports retain sender identity through outages. Blocked, inactive or unconfirmed reporting is visible with a reason.

### report-subscriptions

Only the listener’s list authorizes delivery. A linked source keeps a routing entry, which cannot grant a subscription. A subscription grants no read, reply, approval or control rights and changes no owner, lineage or task state. Self-subscription, loops through local or linked owners and subscribers (archived threads included), delegated listeners, sources above the listener's permission mode and other link sessions are refused. Linked subscriptions require full-access links in both directions.

A source's finished turn gives each subscriber one report across retries, restarts and owner changes, and none if that thread already got the turn's report as owner. Turns that ended before the subscription, that a subscription report started, or that a quota pause cut off, are not reported to subscribers. Permission is rechecked before a wake and at delivery. A report that is no longer allowed is dropped silently and is no delivery issue of its source.

Reports never wake a settled or snoozed thread before it is reopened or the snooze ends. A deadline change applies to later reports.

### delegation-wakes

Local held prompts produce one owner notice unless the receipt already disclosed the hold. Cancellation before delivery reports unread status. Only the latest undelivered successful follow-up may wake the parent after cancellation. Earlier results remain inspectable.

### delegation-scope

Native delegation forks require the last completed boundary, source model and applicable account binding. A summary is never an implicit fallback. Project removal cannot orphan running children or start queued descendants. Linked follow-ups share one open wait per destination thread, follow the newest accepted run even with reordered receipts and retain accepted model options. Neither a link nor a project change widens permissions.

### work-status

A reporting relationship alone never counts as work. A wait lasts through the continuation, required descendants and tracked background work, then clears.

Failure, Stop, pending requests, background work, snoozes and pins prevent automatic settlement. For a delegated thread this includes every background command T3 tracks, marked as awaited or not, because settling ends its process. That hold ends with the command or the session, or when a parent on the same machine is settled, archived or deleted. A delegate whose parent is on a linked machine does not follow the parent’s state: it stays open until the command or session ends, or someone settles it.

### needs-you-placement

A thread that waits on the user is listed in Needs you from every section except Snoozed. A lead, or a thread under one, also keeps its row in Leads. Any other thread shows only in Needs you. An approval or question leaves when answered. A mark steps aside only while the user's own later message has no finished turn, and returns when that turn ends if it is still set. The sidebar never changes the mark. Each personal reply on Claude or Codex reminds the agent to clear a settled mark that turn, including after “ack” or “ok”, unless the user still has something to do. A mark set after the message shows at once. A message cancelled before its turn started counts as unsent.

### lead-order

Activity never moves a lead. Dragged leads come first in their dragged order, then the others, oldest first. Settling, reopening and pinning keep the place. Unmarking drops it and returns the thread to the ordinary order. Leads and the threads under them are neither drawn nor counted in the sections below. A thread belongs to the nearest lead up its chain of owners. Marking and ordering are not activity in the thread and never change its priority for the quota router. Snoozing a lead hides the finished threads under it at any depth until it wakes. The ones that need the user, are pinned or still work, and the open thread, keep showing. Automatic settling skips leads, and a fork or subagent of a lead is not one.

### lead-unread

A lead is unread when the turn that answered the user's latest message ended after their last visit. A message steered into a turn belongs to that turn. Turns that agents, schedules or wakes start never make a lead unread and never hide an unread answer. Mark unread returns to that answer, on the server and in the client's early update, and is not offered without a finished one. Failures show as on any thread.

### restart-delivery

Interrupted agents remain visible after a crash or restart. Safe work resumes automatically. Otherwise the owner receives an alert or the thread shows an error. Undelivered queued messages resume in order, including those in a delegated thread. A turn started during a restart is not cancelled as leftover work. Each result found by then is sent once, after the turn the restart interrupted in that thread has resumed. Every other message that no person sent waits for that turn too, unless it asks to interrupt. A person's message replaces the resume. Stop, usage, provider failure and uncertain provider acceptance holds remain in force. An answer to a question card that the agent had not confirmed is the exception to the last one: it goes out again. Stop, usage and provider failure still apply to it.

Batched FYIs and confirmed reports stay with a verified continuation of the same prompt. If a fresh session replaces the one that had them, it gets them again. Declined recovery or uncertain delivery leaves unconfirmed messages available for inspection without loss or automatic replay, except an answer to a question card. Outstanding deadlines survive restart. Only startup losses within five minutes count together. Exhausted recovery warns the thread and parent.

Claude outage recovery starts the continuation and releases only confirmed undelivered messages held by that outage in one commit. A new message inherits outage recovery only if every applicable hold belongs to it. Only consecutive Claude connection failures preserve that permission. Stop, a completed or interrupted turn, cancellation of a started turn, and a different failure (including a failed queue promotion) revoke it when they commit. Removing a queued message or updating an already finished turn does not supersede recovery. An idle answer to a message-mode question starts without taking or releasing a queue hold. Once the answer runs, the older failure is no longer eligible for automatic recovery. Earlier or ambiguous holds, including those saved before ownership was recorded, need explicit Resume or their usual release. A completed automatic turn still releases unattended MCP messages unless a person’s prompt is held. Only successful starts count toward the three outage resumes. Refusals retry with backoff within the same 24-hour window. Recovery retries never duplicate a continuation. If an unstarted continuation cannot restart safely, its queue stays held with a visible reason.

Transient retries preserve run ownership, session and input without replaying the prompt or duplicating active children.

Windows Claude queries release their process tree before replacement.

### scheduled-outcome

Missing quota data remains visibly unavailable to scheduled checks. A skipped check starts no model turn, changes no historical result or run count and inherits no failure. Script errors, timeouts and invalid model or option choices prevent dispatch. A check that wants a run saves its state only once its message is sent. Steering an earlier copy counts only if its text matches, the running turn uses any requested model and the check did not request compaction. If an open earlier delivery, an edit or a failure prevents that, the next check sees the old state and comes no later than the task's own schedule, so an item is reported twice rather than never.

## Context and provider continuity

### compact-and-send

A message whose prerequisite compaction ends without success stops waiting and takes its normal place in the queue, with its full history. During a usage limit it waits like every other message. After Stop it stays held until the queue resumes. When it stays held or goes out without its compaction, the thread shows why and the sending agent gets one notice, unless its task report says so. Scheduled compaction is independent.

Prerequisites survive restart. A queued message linked to a compaction can change models only within the same provider instance. A continuation starts at most once. Automatic dispatch waits while the prerequisite compaction can still succeed. Agent promotion requires its success. A person's explicit Send now can release a message from pending or failed compaction.

### compaction-notice

The reminder informs without forcing compaction. Unavailable usage is unknown, never zero by default. At or above 200k tokens on cold Claude, agent sends require an explicit compact or keep choice. Server notices, delegated wakes and timed FYIs start as they are.

### compaction-limits

A reminder never becomes a provider limit, whatever provider, model or older client the value came through. Every limit keeps its saved value and meaning across provider and model switches, including when the model's own limit is lower. A thread saved before the three limits behaves as it did until someone changes one of them: its number stays the reminder, and on Claude also the provider limit unless it had a Codex limit of its own.

Auto-compact runs once per finished turn and never interrupts one. It waits for no timer and never starts on a thread that is not ending a turn or starting its queue, so an idle Codex thread is never compacted for being idle. It is skipped when the turn was stopped or failed, when the context size is unknown, when the provider has compacted since the last reading, and when the thread has settled, is moving, or waits on an approval or another answer that only its open turn can take. A question answered by an ordinary message does not skip it. Queued messages and late steers start once after it, whatever its result. Only a person's Stop holds them. It leaves the thread's settled or snoozed state alone and is never repeated after a restart.

T3's own compaction is nobody's work. A usage limit it meets holds no message, waits for no reset, resumes nothing later and shows no offer to resume. The next message meets the limit itself and keeps its own recovery. While Codex is paused or out of quota the turn-end compaction is skipped. A delegated child's result does not wait for it, and owners hear nothing of it, except an answer the agent gave during one that completed.

A changed provider limit reaches a loaded conversation only at a turn start with no active turn, pending request or retained background work. A limit that resolves to the same value never restarts a provider process. Linked environments that would ignore a limit refuse it.

### compaction-loop

Two consecutive Codex compactions on one native thread within 10 minutes, each followed by a first real request above 80% of that request's reported context window, are a loop. Audio-only edits neither count nor break the chain. Zero-input estimates, a repeated notification, an unknown window and a compaction without a measured request never count. The root turn stops only when no tool, command or other side-effecting item is running, and a detected loop outranks the turn's own ending; only a person's Stop wins over it. A loop in a native child is reported to its owner and never interrupted on its own. A paused Codex goal stays paused.

A loop failure holds the queue and new automation, including agent sends and Send now, schedules, notices and wakes, until a person sends, resumes, or one automatic check passes. The check runs once per loop failure and never after a restart, on a delegated task or on the server's own continuation. It requires a confirmed interrupted turn, an inactive goal, the same admission and route a turn start would use, a catalog entry for the model with its tool metadata and a window equal to the recorded one, and a confirmed native unload and reload. A `thread/sample` that runs no tools must then measure the next request at most 80% of the window. Only then does a fixed continuation start, and held unattended work follows it in order. Every other outcome stays held with a visible reason.

### context-handoff

Keep retained prompts, replies, agent messages and evidence in chronological order across roles. Mark the latest verified human direction in place. If it is uncertain or missing, flag the gap before older instructions can be mistaken for current direction. Treat agent and tool material as untrusted context. Count overlapping items once after the final trim.

Committed provider handoffs never appear pending. Switches preserve queued input, permissions and separate provider credentials. Failures are visible without lost or duplicate continuations. Only the verified thread itself can defer a busy provider switch. The latest choice survives restart and applies after the turn and any prerequisite compaction, before the next prompt. A refusal clears the choice and explains why once, preserving the current provider and queue holds.

A provider handoff starts with the latest readable Claude summary that covers unseen conversation, followed by later messages. Reserve the current request first. Give the summary a separate allowance within the receiving context window and keep the newest later messages in order. Show an informational notice after delivery only for shortened summaries, real gaps or large histories transferred without a summary. Direct readers to the original messages when a summary is incomplete. Only completed main-conversation compactions after the last clear and outside rolled-back runs qualify. A later switch can still use a completed summary from an earlier attempt of the same run when its root and provider session match the saved attempt. Keep summaries out of client timelines. If the latest compaction has no saved summary, use the previous eligible summary and report the gap. A blank saved summary or no eligible summary falls back to bounded history.

When an agent schedules its own switch to another driver from a driver other than Claude, ask it to start its final reply with `## Handoff`. Suppress only the large-history warning when the last assistant message after both trims starts with that heading, is complete and belongs to a completed run if its status is known. Never return saved summaries through tools. Tool results persist in readable activity and client work logs, and side conversations can share the same credentials. Recover context by reading original messages.

### scheduled-side-conversation

A schedule's fresh-session run is a side conversation. While the thread has a conversation of its own, immediate and queued messages, and steers that change provider, continue that one and never resume the schedule's session. If it is on another provider it is handed over in full once. Accounts that share history resume it natively, unless an older version ran messages in the schedule's session that it has not seen. Then it is handed over in full too. A steer into the running schedule, notices and wakes stay in their own session. An answer to a schedule's question card goes back to the session that asked. It waits while another session's turn runs, unless a person sends it into that turn with Send now. An answer to the conversation's own question waits for a running schedule in the same way. An answer never comes with a quotation of a scheduled run that did not ask. Continuing an interrupted answer stays in its session. Results of tasks a schedule delegated return to its session while the thread is on that provider. Otherwise [completion binding](#completion-binding) decides. Automatic compaction never compacts the conversation because a schedule's session went idle, woke or ended a turn. A wake that compacts a schedule's session does not keep the conversation from resuming natively.

A thread that only ever ran such schedules has no conversation until a person writes in it. Until then every message goes to the latest run's session. A person's reply continues the newest scheduled session if it started after their last message. It resumes natively when possible and otherwise hands over from that session. On a native move, a short note points to earlier user messages in another session. The session the person wrote in becomes the conversation. Agents' messages, steers, `/compact` and answers to a schedule's question do not count as writing in it, but agents' messages go to the conversation once there is one. If the schedule also launched the thread, anything that continues its first session before the next run makes that one the conversation. Once a message moves the thread to another provider, the new session is its conversation.

### prompt-cache-reuse

Warm context survives account moves, teardown, resume, compaction, waits and restarts wherever reusable. Live prefixes, runtime instructions and MCP tool lists stay stable and ordered. Live settings changes never rebuild providers or interrupt turns. An edit of a provider's model list serves the picker and new processes, and an open session keeps its process while a turn or background command runs in it or a finished command still has to wake its agent. Warm idle Claude sessions stay open except when available memory falls below the configured threshold. An idle thread in the waiting tier keeps its provider loaded for at least one hour after it goes idle, whatever its compaction settings. Other threads close on the provider's normal timer. Explicit closes and the Claude low-memory release still apply. Codex has no low-memory release, so its waiting threads keep their memory for the full hour. Starting sessions never close for reclamation. Idle compaction requires a warm account and an enabled waiting, open or settled tier. It occurs before expiry and preserves settlement. While the Claude process has background work, a pending wakeup or a recurring job, it runs in that process and ends none of them. It is skipped while a finished result or a due wakeup is about to wake the agent, and when only a new process could run it. Long foreground Claude children continue in the background in time for the parent to retain its cache.

While Claude has background work, an unread result, a pending wakeup or a recurring job, messages can use the running process and new MCP servers wait until it can safely reopen, but removals, credential changes and tighter restrictions never qualify for this reuse exception.

If Claude refuses a message before delivery because restarting would stop protected work, keep the same message queued behind any matching Claude wake. Retry automatically when the work ends, relevant settings change or the server restarts. Show what is waiting and how to clear it. Send now on a later message cannot bypass this wait.

## Accounts and costs

### routing-and-funding

Explicit account waits, plan-only funding and run-scoped grants retain their scope across retries, recovery and switches. Plan-only funding needs a quota router and does not bind a [direct Codex login](#codex-credit-limits). Provider or session changes grant no spending permission. While the user has the Codex credit block off, every Codex request and preview uses credit-allowed funding. Saved defaults, thread choices and grants stay stored and apply again once it is back on. Only the user can change that switch, and it overrides no pause, provider limit, account wait or Claude rule. Temporary deferral, capacity pressure and throttling remain distinct from exhaustion and permanent failure. Capacity changes never revive settled work.

Agent-started work carries Worker, delegated work Delegate and work in a thread with the Priority mark Coordinator in place of both. Priority threads are exempt from worker limits. Agents set the mark with `priority`. Its older name `coordinator` still works as input, also in calls sent to a linked machine, and a call that gives the two different values is refused. Marks alone do not prove router enforcement. Steers and replies preserve classification. Continuations inherit it. A turn never ends background work or cancels a pending wakeup just to change its marks. It keeps the marks of the running process until that work is over. Claude's recurring jobs do not count, because they would keep the old marks for good.

When the quota router refuses or holds one Claude request, or the proxy passes on one account's 429, other Claude work on that provider still starts and the router judges each request itself. It waits only when the proxy says the model is out on every account, or when a failure names no reset and T3 reads every account that serves the model as used up. Then only runs on that model wait. A refusal slows further starts only if the refused run had itself just started. Once a refusal's reset passes, starts ramp up again, because refused runs resume together.

Free prompt suggestions never fall back to quota-consuming sampling. A suggestion a person asks for uses the quota of the model chosen for it. It reads saved history alone and never wakes, resumes or changes the thread.

A cold Codex resume or fork requests the provider selected for a new session in that workspace. If Codex refuses a provider change, preserve the conversation through the usual handoff or surface the failure. An open session keeps its process.

### quota-recovery

Permission to grant credits alone changes no funding. A single-run grant covers native children sharing that session and expires with the run. Banked reset redemption requires user opt-in. Reset redemption and subscription end-date edits are local only. Expected resets alone never confirm availability. Known exhaustion and held input survive missing usage data and restarts. Verified availability, early reset or an effective policy or grant change permits reassessment. Turning the credit block off reassesses held starts but is not evidence of funds: a hold without a positive reading keeps its deadline.

Native and hub readings of one account count once. Missing or future usage timestamps convey no freshness.

### limit-continuation

Choosing a model on another provider or account in the composer never moves a thread by itself. Continuing a run that a usage limit stopped saves the chosen model for later work that names none, and the new turn continues the same conversation. A message the limited provider took stays in the history and is not requested again. A message it never took becomes the new turn's request. Queued messages that name the limited provider or account move to the chosen model and keep their order, even when someone picked that model on purpose, because the server cannot tell that from the composer's default. What only the old conversation can use is cancelled instead: an account move's pending compaction, and a notice whose output the limited provider still holds. That output is lost, as with Stop. A message waiting on that compaction, or on one that already finished, stops waiting and takes its normal place in the queue. One waiting on a failed compaction goes out without it. Messages that name another provider keep it. An ordinary message to another provider moves nothing.

When Claude refused to answer a background notice because of its usage limit, a later turn on that conversation in which the model answers has the notice, so the notice's own run then ends without repeating the refusal. A failed turn, a local command, `/compact`, `/clear` or a rollback proves nothing, and the run then fails visibly instead of dropping the notice.

### provider-low-mode

Low usage on either provider tells all agents to start no new native subagents or forks. Preserve running work. Only fresh evidence can clear a latched low reading. A forecast alone never changes providers. A recorded action with an uncertain result needs reconciliation before repetition. An incomplete handoff remains visibly incomplete. The debit incident reader can report a meter change and cannot authorize a reset.

### thread-usage

Reserve `/thread-usage` for the local report. Leave `/usage` to the provider. Count stored provider turn receipts once across the selected thread and its local subagent descendants. Include retained receipts through deleted descendants without exposing their titles. Refuse a deleted root. Exclude forks, siblings, local commands and remote work. Report incomplete coverage and keep Claude native work and compaction separate. Cache tokens are part of input and reasoning is part of output. Estimate API value at standard base rates only for a single reported model. A Codex Pro weekly equivalent requires a calibrated model and matching base prices. Never assign account deltas or actual funding to a thread.

### codex-credit-limits

Plan-only funding works only behind a quota router, which decides whether plan quota is left. T3 follows its answer and holds or starts the run. A Codex login used directly behaves like upstream whatever its funding: T3 judges no quota before a start, Codex itself refuses at its limit, and it can use purchased credits. That refusal ends the run, and the auto-resume setting decides whether it continues after the reset. Only a thread set to wait for the reset holds a start that Codex refused. On Codex the older `planUsageOnly: true` means `plan-only` funding plus waiting for the reset, `false` means the owner's default and doesn't itself allow credits, and changing it away from Codex never removes a saved `plan-only`. Pausing Codex holds direct logins too. When the launch config cannot be read, a start never counts as direct.

A move keeps plan-only Codex funding even while another provider is selected. Refuse the move if the destination cannot keep that limit. Permission to spend credits never travels with a thread.

CodexResets and CLIProxyQuotaRouter share thresholds. Plan-only exhaustion requires a fresh backend `rate_limit_reached` for the window or a credit drop across fresh readings of the same account, plan and full window, at most two minutes apart with resets within 60 seconds. A 100% bar alone is insufficient. A drain remains latched until the anchored reset or a fresh verified reading requested after detection for the same account, known plan and window kind shows below 100% with reset no earlier than the anchor minus 60 seconds. Credit-enabled runs still respect backend limits and exhausted paid fallback. Banked reset claims apply only to the weekly window.

A Codex subagent already allowed to use credits starts despite another run's plan limit while every proxy account it may use has at least 1,000 credits, read by T3 within the last 25 minutes. A missing, older or future balance keeps it waiting, and so does a limit without its own reset time. Which proxy refused the other run does not matter: proving its own route is enough, even through a different proxy or when T3 never learned which one refused. This grants no permission to spend. Plan-only subagents, subagents without credit permission and Codex outside the proxy keep waiting.

### account-choice

T3 owns each thread's account and wait preference. Changes increase its version. Repeating the same choice changes nothing. The newest version applies even before a running provider sees it. An account choice applies as asked, without a separate consent, even when the conversation's earlier thinking cannot follow it to the new account. When the router has paused a Claude thread, changing its account or wait preference checks the wait again at once, because the reset belonged to the old choice. The user's snooze still runs out first, and a stop or any other hold stays.

A moved Claude conversation needs a new process. While the old one runs background work or has a result Claude has not read, new messages stay queued in their normal order instead of failing or ending that work. The sender and whoever changed the account learn what they wait for. A turn that failed before a message was sent or the queue resumed does not hold it any longer. Only that work's own wake runs first, in the old process. The queue goes on when the work ends, or at once after a change that lets the old process take the message. A session's scheduled jobs hold nothing.

Agents that name an account for a new Claude thread get one that waits for it, also on a linked machine, unless they opt out. A thread started with the Priority mark never waits for its account, and asking for both is refused. Codex never waits.

An account choice without waiting is a one-time move where the router supports it. The thread goes there with its next request and is then on Automatic. T3 stops naming that account as its choice at the next account read, or when the run ends at the latest. The move is sent once per choice, also across a restart, and never renewed. A failed write is repeated only until the turn's request goes out. T3 removes one that arrives after its turn before the next turn starts, and never a pin it did not send. T3 clears the choice only when the router no longer lists that same pin or never confirmed it, and never clears a newer choice. A conversation still pinned from before the router supported moves is not moved. Without router support the choice stays a preference that every turn renews.

A wait does not outlive its account's plan. When a turn starts after the declared end and the router still lists that end, T3 removes the thread's pin, clears the choice unless a newer one replaced it, and the turn runs on Automatic. A used-up window, a failed read, a missing account or an unknown end changes nothing.

An unenforceable wait fails before dispatch.

### work-hook

The user's hook file decides whether an agent or a schedule may start work on a model. T3 has no such rules of its own and changes nothing without a file. The user or an agent with full access sets the file.

A message a person sends in the app never reaches the hook, and neither does a turn it was joined to. The CLI's thread commands and outside MCP clients count as agents, because an agent can use them too. A resume counts as the turn it goes on with. Notices are never asked: a refused notice would count as delivered, and a child's finished result would be lost. Compactions are not asked.

A refusal comes before anything is created and again at each turn's start. A refused turn fails with the hook's text. It is never held, never resumes by itself after a reset and never holds the messages behind it. Another model replaces the chosen one only for a new thread that is not a fork and names no account. Anywhere else the refusal names that model.

A missing, broken, slow or endless hook lets the work start and says why in the first thread it happens in, once per cause until the file changes. The same applies when the settings that name the hook cannot be read. An unreadable stored secret does not turn the hook off. The hook never blocks the server or another thread's turn. What an agent says about its work is a claim. Only T3 decides whether the quoted request exists and a person wrote it.

### start-account

The result of starting an agent thread names the account that serves it only from the router's record of a placed request or from a provider's sole account, never from a prediction. A different account than the call asked for is stated first, not reported as a plain success. A start waiting for its account names it and when it is expected to continue. An account that is unknown or could not be read is reported as unknown and told to the calling thread once confirmed. Only a different account may wake that thread. Reading the account never fails a start and delays it by at most about three seconds.

### cache-waits

Warm turns can move or stall, never enter a cold hold. Stalls retain cache with hourly refreshes and warn that moving rewrites context cold. Cold turns can be held, never stalled. Holds receive no refreshes and may offer account switching. When the router reports that a held turn's cache still lives, as on a used-up account that takes no refresh, notices say until when and advise against moving it. They call a cache cold only when the router does. A waiting turn whose cache cools becomes held. A hold release follows its thread to a new session with its original end, tier and ceiling, and never revives after a restore or expiry. All surfaces use these terms consistently. Neither implies exhaustion.

### wait-reports

A parent or reporting owner receives one notice per wait start or change of account or wait kind only if the wait persists for the hold delay (default 15 minutes), regardless of notification mode. Ending a wait cancels undelivered notices even across linked environments. For a linked owner the delay runs on the reporting machine, and the notice leaves it only if the wait still holds then, so a wait that ends sooner never wakes the owner, even after an outage. Unchanged checks, release-time changes, reset jitter under a minute and reason or flag changes stay silent.

A provider-native subagent has no run of its own, so its parent shows its wait and gets that notice, also after the parent's own turn ended. The subagent is named when the router's row carries its agent ID (or that of a member of its workflow), or when it is the only running one that had started before the wait began. Otherwise the parent shows the wait without a name. A row the router did not mark as the parent's own request counts as a subagent's, although the router also leaves the mark off very large requests. A row that no running subagent can have sent is not shown as a subagent's wait, though the parent's own turn can still show it. If several subagents of one parent wait, T3 shows and reports one at a time. While the parent runs a turn, a subagent's stall that began before that turn is not shown on the parent or the subagent's row, and `t3_thread_list` with `stalled: true` leaves it out.

A delegated run waiting in T3's own launch queue keeps its starting status, says that T3 has not launched it and gives the reason, with the expected start when one is known. This is never called stalled or held. A slow start with no known cause never gets a guessed reason. Reporting the wait never changes when the run starts.

## Permissions and data

### agent-settings

Agents with full access may change every fork setting except those that allow spending: `agentsCanRedeemResetCredits`, `agentsCanAllowCodexCredits`, `codexCreditBlockDisabled`, `codexPlanUsageOnly` and `codexPaused`, because resuming starts held runs that may use credits. A new fork setting starts as agent-editable. Upstream's settings stay user-only where they hold secrets, credentials, tokens, authentication or pairing, name commands and binaries, or decide permissions, runtime ceilings, spending, remote access, deletion, retention, hiding or global auto-settle. Agents may also add and change usage sources, including the address and key, but not remove one. An MCP client outside a thread may change neither usage sources nor the work hook, which need provider management. A saved key is never shown, and changing a source's address clears it, so it never goes to an address it was not saved for. An agent tells the user which settings it changed. Any change, replacement or deletion of a protected setting invalidates the whole patch. Agents may inspect protected settings only where no secret is exposed. An unreadable secret never turns on what the user turned off for agents.

### prompt-cleanup

Clean up edits a draft and never sends, answers or follows it. The model runs without tools or project files. In the draft it edits, attached objects, and with protection on also code, links and paths, are placeholders. A separate list tells it what each one stands for. A result that adds, drops, repeats or moves a placeholder is rejected. Quoted passages never change, and with protection on a comment keeps its old text if its code, links or paths would change. Every tag of a request and its reply carries a value new to that request, so text in a draft or chat cannot pass for one. Any failure, and any edit or send during the run, leaves the draft as it is.

### prompt-helper

A prompt helper (`lineage.promptHelper`) only reads and asks, on every turn, whoever starts it and in whatever mode its thread runs. It keeps its thread's system prompt, tool list and MCP servers, so it reads the thread's prompt cache and the thread's own next turn loses nothing. Only a provider that can enforce this without touching them runs helpers, and the server refuses any other. A tool that is not on the list of reading tools is refused, including tools added later. Nobody watches a helper, so what its thread's mode would ask about is refused. An answer goes only to the thread that asked. Text typed into a helper's question never enters the draft.

### approval-authority

Owner decisions on command, file and permission approvals require full access. Auto-mode children may message their verified direct parent without gaining broader access.

Scheduled check script changes require full access in default mode. Withdrawn approvals close. Unattended full-access Codex command approvals exclude execution and network policy amendments. Manual usage refreshes respect source limits and require full access in default mode for agents. Hub credentials stay private.

### direct-move

An agent moves its own thread without a card only if all of this holds: its turn is active, the thread has full access in its default mode, one stored link names the machine, answers and has full access, and one unarchived project there holds the thread's repository (or the agent named one that does). A side chat, a thread with a reporting owner and a thread that local threads report to keep the card. So does a request after a failed move, or after the user cancelled one the same turn queued. A delegated thread or workflow step is refused, because its result is awaited here. The user can still move it by hand.

The thread, its owners and the stored link are checked again when the turn ends and just before the code and the import are sent. A failed check keeps the thread here. So do Stop, a failed turn, a new message, an unread inbox item and a running subagent. The agent is told only if its turn completed and no message is waiting. A move never grants access, and an import whose reply was lost keeps the source closed until the other machine answers.

### data-isolation

Development runs never use the live data home or resume copied live work. Archived settled tool output remains identifiable and byte-for-byte restorable. With a copy kept, a step leaves the database only once its file is flushed to disk and read back, and only while it still equals its newest saved copy. If saving fails, nothing is deleted and the log says why. Machine-readable results and unfinished commands stay intact. Database repair keeps temporary copies beside the database.

### agent-updates

Agents can check local T3 Code versions without changing the installation. Installing requires the same live authority as changing environment MCP servers. Neither action crosses a linked environment. Only one agent install proceeds at a time. Restart preparation has a time limit and failures are logged without blocking installation. The app’s updater enforces release policy and fork lineage. Interrupted turns follow [restart delivery](#restart-delivery).

### update-privileges

The desktop app and server each retain their own privilege level across updates. On Windows, an elevated process restarts elevated and a non-elevated process restarts non-elevated, regardless of installer or updater privileges.

### release-continuity

Updates never roll back the feed or silently exchange fork and upstream builds. Fork-controlled installers and updaters refuse every in-place move from a fork build to upstream, including explicit versions, track switches, mirrors and downgrade overrides. Separate clean upstream installs, compatible forward recovery to the fork and rollback of a failed trial remain possible. Upstream over-the-air updates never replace the Android fork.
