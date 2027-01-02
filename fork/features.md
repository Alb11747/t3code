# T3 Code fork features

Capabilities, controls and defaults across supported clients and tools. [Product rules](rules.md) cover interactions, failure cases and limits.

## Provider recovery preview

The server defaults to ordinary routing. Set `T3_PROVIDER_LOW_V2=1` only for an isolated trial. The server reads `provider-low-v2.json` and `provider-low-v2.restart.json` in its own `~/Local/Agents/State`. The highest valid revision wins, with primary winning ties. Expiry alone never changes the published decision. Low usage on either provider restricts new agent-native launches globally and tells affected leads to checkpoint omitted work each turn. If neither copy validates, both leads checkpoint and new native starts are temporarily restricted until a valid reading returns. Unknown usage provides no evidence for switching.

T3 checks agent-created forks at dispatch and native execution. User forks and fresh durable delegation remain available under existing rules. Claude relies on permission and pre-tool hooks, with updates at prompt, child start and tool-batch boundaries. Codex requests both multi-agent flags off on load and sends changes to active turns. A busy session can retain earlier capabilities. Codex exposes no verified per-spawn veto here, and Claude enforcement depends on hook delivery. Treat native enforcement as advisory. Clearance leaves other holds in place.

For a separate inventory trial, `T3_SWITCH_SHADOW_NAMESPACE` names the local environment and `T3_SWITCH_SHADOW_LEADS` lists comma-separated local thread IDs. Use a private server home outside source control and sync. The reader writes ordered opaque references and an incomplete handoff under `~/Local/Agents/State/switch-shadow`. Internal replay checks a specific source run against the committed history and input revision. A changed sequence invalidates that replay. The private preparation helper can still use authorized current prompts, steering and open work. It budgets messages and preceding finals before notes and tool evidence, labels unverified text and lists omissions for lookup. Prepared text stays in memory. Gaps do not veto transfer. Keep Stop, single ownership, approvals, strict funding and independent holds intact. Check uncertain effects before repeating the affected action.

Only the local owner of the incident recipient may set both `T3_SWITCH_LOCAL_MAIN` (thread ID) and `T3_SWITCH_SOURCE_ID` (configured hub ID). This independent reader can queue a real alert even when switching is disabled. It reads the persisted debit trip via the existing next-pick response and uses an incident-specific message and command ID. It cannot reset the trip.

There is no live automatic-dispatch entry point. Before integration, verify real SDK refusal identity and header persistence through retries and reused sessions, current owner eligibility, a durable local claim with Stop and standby fencing, and safe preservation of action restrictions. Prove both directions on throwaway data first. Remove the trial environment settings and restart the isolated server to disable the readers.

## Messages and threads

### FYIs, steering and Queue

Passive FYIs stay in the inbox outside Queue. By default they wait indefinitely. With `priority:'fyi'`, `deliverWithinMinutes` wakes the recipient when due. The next eligible prompt includes all eligible pending FYIs. While a Claude agent works, its next tool results also carry pending direct FYIs that fit, without an extra request ([boundary FYIs](rules.md#fyi-boundary)). An [active hold notice](rules.md#wait-reports) becomes eligible only after the full configured delay. Cache expiry cannot shorten that delay. Steer targets active work. Queue requests a later turn. MCP Auto and Steer can start an eligible idle thread. Auto uses native steering where supported and otherwise stays pending ahead of Queue. With Claude tool-boundary delivery, steers wait for the next safe boundary. Thread reads list a standalone direct FYI among messages once it is attached to a run ([history](rules.md#fyi-history)). [Delivery guarantees](rules.md#steer-delivery)

After reconnecting, use `t3_queue` with `action: "receipt"` and the original thread and message IDs. The receipt distinguishes attachment, provider confirmation and the receiving run’s status. A later provider receipt can confirm a steer. A completed run alone proves neither delivery nor acknowledgement. A recorded conversation binding hold is historical and can exist even if the message never reached the queue. Unknown or uncertain delivery is unsafe to retry automatically.

When Claude becomes reachable and the connection failure is still the latest turn, the interrupted work continues before messages waiting on that outage. An answer to an open question can start its own turn while the queue is held. Once that turn succeeds, is cancelled, or fails for a different reason, your held prompt waits for **Resume** even if Claude goes offline again. The same applies to a server notice or a background task that cannot start. Stop still holds your prompt and the MCP messages waiting with it. Use **Resume** for a prompt held before the outage or saved by an older version that did not record why it was held.

### Thread addresses

Tools accept thread links, encoded IDs, short IDs and task handles. Aliases resolve to one visible target per send or scheduled occurrence.

### Start receipts

A launch, delegation or send that starts work reports the exact run's acceptance, hold and expected release, failure or unconfirmed start. Agent Send now targets one queued user message on an idle thread and respects funding, setup, archive and compaction guards. Queue reads name who each message is from, when it was requested and its sending thread or schedule. [Queue origin](rules.md#queue-origin)

### Thread history

Thread notes supplement or explicitly replace opening reference reads without changing history or provider input. Author and text search spans selected threads, projects or all accessible history, including archived and delegated work. Text queries match all words in any order and double-quoted phrases exactly, newest first by default. When a result is too long, comments on quotes are kept first, every quote shows at least its beginning if there is room, and each cut quote is marked. Cursors preserve the search order, including insertion order for polling. When `more` is true, continue even after an empty page. Final answers remain visible outside progress folds.

### Find in thread

While Find is still counting in a long thread, web and desktop show the matches found so far as `X/Y+`, and Previous and Next already work among them. With only one match known, the bar shows `1/…`. The selected match stays in place when newer counts arrive, although its number can change as earlier matches are found. The bar says that it is searching until there is a match, and shows `0/0` only when the whole thread has been searched. The server counts from the reading position outward and does not render messages that cannot match, so the exact count for an uncommon word arrives several times sooner than if it rendered the whole thread. The mobile apps have no Find in thread.

### Settlement and reset snoozes

Per-thread auto-settle follows global settings, never settles automatically or settles on successful completion even when global rules are off. Agents may change this thread override. Manual reopening lasts through the next turn. A reset snooze follows the account last used and the chosen window. An unavailable explicit window fails without substitution. Without a specified window the latest blocking reset wins, otherwise the next reset. Manual snooze remains independent of automatic recovery.

An agent can mark a thread as needing the user, with a reason. The mark reopens a settled or snoozed thread, blocks automatic settlement and shows **Needs you** on its row, also while it works. It can carry a deadline: rows then show the time left (**Needs you · 5h left**), then **Overdue**, in place of the working time, and the hover card on web and desktop shows the full date and reason. Passing the deadline sends nothing and never clears the mark. A new reason without a deadline removes it. The mark never changes the auto-settle choice, so clearing it restores that choice. Settling the thread or choosing an auto-settle behavior also clears it. On web, desktop and the phone a new mark notifies once, like a question, in place of that turn's completion notice. A new reason sends nothing. Turns that start later report their own end. A mark on a subagent notifies nobody. While marked, an idle thread counts as waiting, so it compacts from the waiting minimum before its cache expires and keeps its provider loaded for at least an hour. Setting or clearing the mark rechecks compaction at once. Claude and Codex see the reason on every turn a person starts and are asked to clear the mark when the reply settles it. Other turns remind them once per mark and session, and again after compaction. Other providers get no reminder.

### Quiet finished turns

With **Only when a thread needs you** on, a finished turn makes no sound and shows no system notification or in-app toast on web and desktop. Questions, approvals, failures, usage limits and **Needs you** marks still alert. The switch is available while in-app toasts or the notification mode is on. Default: off.

### Issue watches

A GitHub issue watch survives turn completion and counts as awaited work. Another account's comment or issue closure wakes the owner. Closure, unwatch, Stop, explicit settlement, archive or deletion ends the watch. Eight consecutive read failures or ten consecutive wakes end it with a final notice. Forks and children never inherit watches.

## Coordination

### Reporting owners

A thread can bind one authorized local or linked owner at launch, change it or clear it. When launching elsewhere, "caller" and bare owner IDs refer to the calling environment. Default `fyi` puts ordinary results and settlement in the inbox and wakes on interruption. `settle` reports when no work is ready, `turn` after each turn and `never` retains lineage without ordinary reports. [Reporting boundaries](rules.md#reporting-owner)

Thread lists on web, desktop and `apps/mobile` can fold reporting threads into a folder under their owner. Snoozing the owner takes the folder along: finished threads, also failed or limited ones, stay hidden until it wakes. Threads that need the user, are pinned or are still working, and the open thread, keep showing outside it. Settling an owner does not hide its reporting threads, because a settled owner never wakes to bring them back.

On web and desktop, the header path of a thread that another thread launched shows the thread it reports to, or the launching thread if it has no owner. Subagents, side chats, forks and workflow steps keep showing where they came from.

### Leads and Needs you

On web and desktop, the sidebar has two sections above the ordinary threads. Each shows only when it has something in it.

**Needs you** lists every thread that waits on the user, except snoozed ones: approvals, questions, steps only the user can do, guest messages and marks an agent set. A row gives the reason, the time left and the lead the thread works for. Soonest deadline first, then the longest wait. Drag a row into the composer to mention its thread, as from any other section. [Needs you placement](rules.md#needs-you-placement)

**Leads** lists long-running owner threads. **Mark as lead** in the thread menu adds one, and agents set `lead` with `t3_thread_launch` or `t3_thread_configure`. Threads that report to a lead, directly or through another thread, fold under it with the running ones first. A lead is one line: its project icon unless the row layout hides it, its title, how many of those threads run in parentheses, a dot for an unread answer, and an icon while the lead itself works, waits, failed or needs the user. The threads under it show their state as an icon alone. The section folds to one line. Leads keep the order they are dragged into, and new ones follow, oldest first. Snooze a lead to put it away with its finished threads until it wakes. Settle a lead to finish it: it moves to Settled and keeps its mark and place. A lead is unread only for its answer to the user. Default: no thread is a lead. [Lead order](rules.md#lead-order), [lead unread state](rules.md#lead-unread)

### Report subscriptions

A thread can subscribe to the finished turns of up to 100 local or linked threads without becoming their owner. Paste a thread link in the source picker to add a linked thread. Both environments need a full-access link to each other. Unsubscribe even when the source is offline. Each turn arrives as one short, passive report for a quiet review. Reports wait for the thread's next turn or an optional deadline of up to 24 hours, counted from the oldest unread one. The Subscriptions section in web thread details, and **Subscriptions** in a thread's menu on mobile, adds and removes sources, sets the deadline and lists subscribers. Agents use `t3_thread_configure`. Default: no subscriptions and no deadline. [Subscription boundaries](rules.md#report-subscriptions)

### Owner attention

Notifying owners receive actionable questions, approvals and sign-in requests immediately. Failures use a timed FYI (default one minute) or the next tool boundary for a busy local owner. An authorized owner may answer questions.

### Delegation

Authorized hooks, scripts and CLI callers can delegate under a named parent within their permission ceiling without starting a parent turn. The parent owns the result. A child can start from a native fork of the parent’s conversation. Cross-project children belong to the selected project. Shared work uses its root and isolated work defaults to its repositories' default branches. Numeric Tailscale addresses remain usable for linking without treating arbitrary LAN addresses as trusted.

To cancel one delegated run, an active owner passes its exact `taskId` and `expectedRunId` to `task_cancel`. Check that the server advertises `expectedRunId` first. Retry with the same pair, including after a lost response. The receipt names the run and distinguishes a cancellation request from a terminal outcome. An unavailable or incompatible linked environment cannot confirm cancellation. Omitting `expectedRunId` deliberately stops the whole child, including later work.

### Parent notifications

When Stop on a parent cancels a delegated task’s automatic retry after a usage limit, the next parent turn names the interrupted task. Local `every_turn` reports finished turns except while explicitly awaited work runs. Inherited `settled` combines successful follow-ups into one wake after descendants and background work finish. Interim results remain readable. Failures, questions and direct messages need not wait for settlement. Linked children do not inherit this policy. If an awaited Codex command finishes during the final answer, the thread wakes once after a successful turn. Awaited Codex commands cease to count on completion, unmark or session cleanup. One marked as needing the user shows **Needs you**, as on Claude.

### Lineage and status

Thread views expose the reporting owner, reachable reporters, inactive bindings, pending inbox count and oldest age where available. Grouping preserves visible pins, attention and hidden reporters' urgency. Direct and nested running counts are distinct. Linked child results retain their child identity. Individual and grouped views distinguish running, queued, held, stalled and finished work. Held server compactions remain visible with controls. Pending deliveries show their reason. A delegated run that T3 has not launched yet shows why it waits and when it should start, in its thread, its sidebar row, `task_status` and thread reads and lists. Its parent counts it as waiting to launch. A subagent that resumes after a usage limit shows that it waits for the limit and when it continues, and one with only queued work shows Queued. Neither has a running timer or counts as running. When the quota router stalls or holds a built-in Claude subagent, its parent shows the wait, also between turns, and `t3_thread_list` with `stalled: true` lists the parent. When T3 knows which subagent waits, that subagent's row on web and desktop shows it too, and the list names it in `subagentThreadId`. If several wait, T3 shows one at a time.

### Interactive questions

Claude questions have configurable minimum and maximum waits (defaults 5 and 60 minutes). Both are capped one minute before prompt-cache expiry. An already expired cache leaves only the configured maximum. Agent-created threads, delegates, subagents, workflow steps and threads with a reporting owner have a 10-minute ceiling. Delivered human input ends the wait immediately. Agent or system input ends it after the minimum. Queued human input and paused queue items wait for turn end. The question remains answerable after timeout.

An agent can also ask without waiting (`t3_ask_user`). The call returns at once with a request ID, the turn goes on or ends, and the answer arrives as a user message: in the running turn where the provider can take one, otherwise as the next turn. Until it is answered, dismissed or withdrawn, the thread shows that it needs input, including after its turn, a restart or a compaction. It notifies once. The same question asked again returns the open card, and the agent sees which of its other cards are open and can withdraw them. Such a card holds nothing back: agents' reports, scheduled checks and the automatic resume after a usage limit still arrive. An owner in a linked environment hears of a delegated task's question while the task runs, as a local owner does. A turn that ended or was stopped cannot post one.

### Moves without a card

An agent asked to move its thread to a linked machine moves it when its turn ends, without a card, if nothing is left to confirm. The thread row records the move, and the reason if it did not happen. Every other request keeps the card, and moving by hand is unchanged. Repeating the request for the same machine returns the queued move unchanged, so a message sent after the first request still cancels it. [Conditions](rules.md#direct-move)

Known limits: a move does not carry a reporting owner along, and reports from linked machines to a moved thread fail. If a link is removed while the reply to an import is lost, the thread here stays closed, because the other copy may exist.

## Scheduled work and models

### Schedules and webhooks

Fixed-time schedules honor the chosen IANA zone. New schedules default to server time. Omission on edit preserves the zone and clearing restores server time. Projectless retries reuse the same per-thread scratch folder. Moving a webhook changes future delivery without changing its URL or signing secret.

### Task models

New threads use the task's validated model and options. Bound tasks default to the destination thread's model. Omitted settings survive edits, including fresh-session and check-script choices. Clearing a task model restores the project default. A new task without an explicit model inherits the caller's selection. Opted-in schedules and webhooks follow newer releases in the same family on the chosen instance, including the bound thread when applicable. A retired selection may fall back to the newest listed family member. No family match leaves the saved choice intact. Unsupported effort falls back to the model default.

### Preflight checks

Scheduled, manual and webhook runs honor the same preflight check. It sees provider, quota, thread and trigger context, retains state across checks and may skip, adjust the prompt or next run, or override the model for one dispatch. For a bound thread the check can request compaction or override session freshness for one run. Fresh sessions skip scheduled compaction. New threads ignore both overrides. The current check and reason are separate from the last dispatched turn. Recurring checks continue while earlier work is queued and are told so. A skip records its state and next run time at once, a run only once its message is sent. [Skip and failure rules](rules.md#scheduled-outcome)

### Model families

Family names select the newest eligible unmarked model. An explicit provider wins. Otherwise eligible caller and default instances take precedence. Linked choices use the destination catalog. Ambiguous models never imply a provider. Receipts expose the resolved selection. Threads and projects retain concrete models. Unbound family schedules follow new releases unless disabled.

### Provider handoffs

Provider changes keep one chronological history. The latest human input is marked where it occurred. A warning points back to activity if the direction is missing or uncertain.

The executing provider and model reflect actual execution, including proxy substitutions, independently of future selections. An agent can use `t3_thread_configure` to switch its own provider after its turn. The tool shows the active and pending selections. When leaving Codex or another non-Claude driver for a different driver, it asks the agent for a concise handoff in its final reply. Choosing the active selection cancels a pending change. Provider switches, including interrupted turns, carry the latest eligible saved Claude summary and recent messages within the receiving context window. When a summary is shortened, history is missing or a large history transfers without a summary, a notice reports how many history items were transferred and skipped after the final trim and explains how to read original messages. It reports the summary separately.

### Prompt suggestions

Free Codex suggestions predict the next prompt after a direct human turn completes in a root thread with ChatGPT sign-in. It excludes agent messages, automated wakes, schedules and delegations and respects attachment safeguards.

On web and desktop, **Suggest next prompt** in the command palette or `mod+alt+g` asks for a suggestion in any idle thread, also after a scheduled wake or an agent's report. Both mobile apps offer the same action from **+** or the hardware keyboard shortcut on supported servers. Accept it as you would an automatic suggestion. On web and desktop it appears in the empty composer, where `Tab` accepts it and `Escape` dismisses it, and never replaces typed text or shows in another thread. The model reads each turn's prompt and final answer, at most the last 20 messages and 24,000 characters. A new fork uses the turn it was made from, and nothing before a fresh start counts. A short message says when there is no suggestion, the request failed or the composer is busy. Settings > Threads > **Model for requested suggestions** picks the model (default: the text generation model), and agents can change it ([quota](rules.md#routing-and-funding)).

## Context

### Compact and send

Explicit Compact and send links one prerequisite to the immediately following message on a supported existing conversation. Both wait behind active work. MCP self-compaction with a continuation follows the active turn. Other targets must be idle. An incompatible pending request, handoff, fresh session or multi-model send precludes the action. [Continuation guarantees](rules.md#compact-and-send)

### Compaction settings

A thread has three compaction limits, with the same meaning on Claude and Codex. Past the reminder the agent is told its context is large. Past auto-compact, T3 compacts the thread once the agent has ended its turn, before queued messages start. Past the provider limit, Claude Code or Codex compacts by itself, even during a turn. Each limit is a token count or off. Off leaves the provider at its own default. No limit changes another. Other providers get none of them.

A limit set on the thread wins. Otherwise the most specific matching rule in Settings > Providers > Advanced (Settings > Threads on mobile) decides, separately for each limit. A rule can match a provider or provider instance, a model, a project and a thread type: Priority (exactly the threads with that mark, saved in rules as `coordinator`), scheduled, subagent, long-running owner (it reports to another thread) or other. By default priority threads and long-running owners get a reminder at 200k tokens, auto-compact at 300k and a provider limit of 400k. Other threads get only the reminder, at 200k on Claude and 120k on Codex. Rules may not auto-compact or set a provider limit below 200k. Changes apply from the next turn. Web and desktop thread details measure context against the smaller of the model window and the provider limit. The bar marks the reminder and auto-compact thresholds inside that range. When the provider limit is the displayed maximum, the Context tooltip gives its source and the full model window. Clients show where each limit comes from and warn when the provider limit would come first or the model compacts by itself before auto-compact. [Limit guarantees](rules.md#compaction-limits)

Notices distinguish last measured context from the reminder and refresh after compaction. Idle thresholds reflect model cost and likelihood of reuse. A settled thread whose last answer lists work as **NOT DONE** compacts from the open minimum and stays settled. Eligibility respects tier, snooze and provider settings. Never also disables one-off idle compaction. Planned downtime preparation prioritizes eligible caches expiring soonest within its budget, reports unfinished work and preserves normal timers. Threads marked as needing the user or waiting on a reply, schedule or background work keep their provider loaded for at least an hour, even with idle compaction off. Other idle providers close on their normal timers. [Retention](rules.md#prompt-cache-reuse)

### Conversation forks

A completed compaction marker becomes forkable after its run settles. Automatic compaction includes the rest of that turn. Native forks require an exact persisted boundary. Inherited history remains pageable through long turns.

## Accounts and usage

On web and desktop, choose or send `/thread-usage` alone to inspect this thread's lifetime usage on the connected machine, including nested subagents and retained usage from deleted ones. Refresh while work is running to pick up new provider reports. The command starts no turn. The separate `/usage` command goes to the selected provider, which determines whether it is supported. The report shows known tokens, estimated API-equivalent USD and the equivalent fraction of a Codex Pro week in percentage points where calibrated. These estimates do not show actual charges or account consumption. Open **Account limits** when available to see account readings.

### Funding and waits

Threads can use Automatic with no preferred account or select a specific account and wait policy. On web, desktop and React Native, picking another account asks first while a large context, 60,000 tokens or more, is cached on another account or the hub has not said yet. The question offers to compact first where the server can. Automatic, new threads, and small or cold contexts are not asked about, and neither are agents. A new Claude thread that an agent starts with an account waits for that account unless told otherwise. With a router that supports one-time moves, a Claude choice without waiting sends the thread there once and then returns it to Automatic. [Account choice](rules.md#account-choice) Codex defaults to subscription quota. This works only behind a quota router: a Codex login used directly can use purchased credits. Agents can set the funding and the wait on new children, threads and scheduled tasks, within the owner's permission for paid credits. An environment-wide switch, off by default, lets every Codex request use paid credits without changing saved choices. After a Claude thread moves to another account, new messages wait until its background work ends, and the queue names that work. When Claude refuses a message because restarting would stop background work, every client names the work, says the message retries by itself and tells how to end the wait. Pausing new work leaves in-flight requests intact. Return-error mode disables automatic recovery and automatic reset snoozing. [Funding limits](rules.md#routing-and-funding)

When a usage limit stops a thread and the composer shows a model on another provider or account, the limit banner, or the limit card on mobile, adds **Continue on**, which resumes the stopped run there. Queued messages that named the limited provider or account follow it in their order. Another model on the limited account keeps the banner's usual options. Where the composer offers Resume, it also continues on the shown model. [Continuing after a limit](rules.md#limit-continuation)

`delegate_task`, `t3_thread_launch`, `create_threads` and `t3_thread_delegate` name the account of the new thread in `startOutcome.account`, by email and plan, also on a linked machine. If the router has not confirmed it yet, a later message tells the calling thread, and `t3_thread_configure` marks it as `current`. A server restart ends that watch without a message. The router reports no account for Codex when a hub has several Codex accounts. [Start account](rules.md#start-account)

Agents act on a stalled or held Claude turn with `t3_thread_stall_action`, also on a linked machine by passing its `environmentId`. The link's access applies there. [Waits](rules.md#cache-waits) A delegate's turn that the router ended to keep quota in reserve offers **Run now** on the usage limit banner on web and desktop and the recovery card in both mobile apps, and as `release` for agents. It continues that turn at once and keeps the thread released until the reset. It is not offered when the account has nothing left.

### Task usage for a local tracker

From the repository root, the trusted host companion can run `node apps/server/scripts/task-usage.fork.ts --db /path/to/statev2.sqlite --manifest /path/to/targets.json`. Keep database access on that host. The command reads one SQLite snapshot and prints JSON. It never starts a server or changes funding.

```json
{
  "targets": [
    {
      "ownerThreadId": "thread:owner",
      "parentRunId": "run:owner",
      "taskId": "node:task",
      "runId": "run:child"
    }
  ],
  "window": { "fromMs": 1797724800000, "untilMs": 1797811200000 }
}
```

Supply up to 100 exact delegation edges per host, including each known descendant and continuation separately. Use the original parent run and the child's run from the delegation receipt. The optional window uses Unix milliseconds, inclusive start and exclusive end. Turns spanning a reset or missing a time stay unallocated for that window. Replace earlier snapshots for the same scope when late usage arrives.

Version 1 reports each target's attempts and turns, provider instance, available native references, elapsed milliseconds per turn and allocated main-agent token subtotals. Distinct retries count independently. Repeated IDs read one current record. Conflicting strong native identities, shared inputs, local commands, incomplete usage, native child turns and unverifiable bindings stay out of the totals. Cache and reasoning counters are subsets. Additional provider usage can overlap other work. Inspect reasons before interpreting partial totals. A null subtotal means no attributable observation. The lookup stops at 1,000 joined rows per target and flags overflow. Remote and moved work requires independent evidence on the owning host. Provider quota and credits are null because shared account readings cannot prove a task debit.

### Task usage for owners

`task_status` includes `usage` for a local task's exact execution run. It reports the provider's main-agent input and output tokens from complete root turns, attempts, retries, and elapsed time once every attempt settles. `coverage` is `partial` when some turns lack counts, which makes the totals a floor. It is `unknown` when no turn reported counts or the turn records are missing. Native subagent and compaction usage is flagged but not counted. The field never reports quota, credits or funding, and remote tasks omit it.

### Work hook

The **Work hook file** setting names a JavaScript file on the server's machine that decides whether an agent or a schedule may start work on a model. T3 asks it when work is requested and again when each turn starts, with the model, its accounts' quota, the thread and what the agent says about the work. It can allow the work, refuse it with a reason the agent reads, or pick another model. `delegate_task`, `t3_thread_launch`, `create_threads`, `t3_thread_send` and `t3_thread_delegate` take an optional `work` with a kind, an importance and the words of the user's request, which T3 looks up. Messages you send in the app are never asked, and neither are notices, so the hook does not limit turns that deliver a subagent's result. `t3 thread start`, `t3 thread send` and outside MCP clients count as agents. A thread moved here from another machine is asked about when its next turn starts. A turn refused at its start shows the reason in its own thread, and the agent that sent the message hears of it only when that thread is its child or reports to it. On linked machines the hook of the machine that runs the work decides. The [example file](examples/work-hook.mjs) describes the question and the answers. [Hook rules](rules.md#work-hook)

### Usage and resets

For the same Antigravity sign-in, T3 can reuse a newer router reading under five minutes old (30 seconds for `t3_usage` and **Refresh**). The reading keeps its original time. Otherwise T3 checks locally and shares successful readings with matching hubs in the background.

Supported sources offer manual usage refresh. Pooled limits weight accounts by plan for each window and show pace and next refill. On web and desktop they use upstream's view and follow **Show usage consumed**, with slices sized by plan and account cards that add the plan's end, Codex credits and saved resets that are ready to use. Mobile account details and agents retain known Codex credits and valid Claude subscription ends across partial reads. An earlier subscription end caps the displayed reset, which then counts as no refill, and web and desktop limits say the window ends. A hub account past its subscription end disappears from usage displays once the provider refuses to read it, and returns when a read succeeds. Valid read times expose staleness. Shared usage views prioritize Codex, Claude and Antigravity, with one active Antigravity source. Agents see quota as whole percents left in the usage tool and in the usage line of their prompts, which covers Claude, Codex and each Antigravity pool. A quota without a recent reading shows as unknown. The prompt line leaves out Claude or Codex when none of their accounts has one. Routing changes identify account switches once and show the assigned account's reset.

**Run now** releases a held or stalled Claude turn in one click until the current blocking reset. Its options set another end, a usage ceiling and whether priority threads go first. An unknown reset requires an explicit end time or permanent release. An optional usage ceiling applies to the account or weighted Claude pool across both windows, and one already passed is refused. Exceeding it restores ordinary policy without stopping running work or changing pins. A release lifts the router's reserves, not the account's own limit, so a thread whose account has nothing left, by the router's live reading, shows **Usage limit reached** with the reset and offers a switch instead of **Run now**, and the server refuses a release for it from any client or agent. A released thread is a priority thread, which the router can move to another account once its own runs out. A release covers the thread until it ends, including later turns that start a fresh Claude session. The banner says **Run now is on**, until when and up to what usage, and **Turn off** ends it for the whole thread. **Change…** on web, desktop and React Native sets another end, ceiling or priority without turning it off. The old release stays in force and on the banner until the router confirms the new one, which then also ends the copies on the thread's earlier sessions. To change an active release, call `t3_thread_stall_action` again with `release` and one of `expiresAt`, `forMinutes` or `permanent: true`. Repeat the settings you want to keep. Omitting `tier` selects `full`, omitting `maxUsedPercent` removes the ceiling and omitting `scope` applies a ceiling to the account. A hold for a usage reserve or short-session cap shows the quota left, the share kept back and the reset when the router sends them, and says when a release's usage ceiling is why the turn still waits.

Run now for an account releases every live held turn the hub reports on that account the same way, each until its own reset by default, after rereading the hub. It skips a pin waiting for its spent account, a thread whose account has nothing left, holds the router cannot override and a thread whose hold moved to another account meanwhile, reports released, skipped and failed turns, leaves pins, idle threads and other accounts alone, and records nothing account-wide. The hub's Routing section groups waiting threads by account with the router's kind, reason and reset, and lists every release in force and every safety-margin override. On web, desktop and React Native, a T3 thread's override can be cleared after a confirmation, which only brings the normal margin back. A release can be ended while its thread is idle.

### Antigravity connected apps

For the T3-managed `connected_apps` server with caller identity enabled, Antigravity sees stable aliases for tools whose prefixed names exceed 64 characters, use unsupported characters or end in the reserved alias suffix (two underscores and 12 hexadecimal digits). The server receives its original tool names. If a successful tool call returns structured data missing from the text, the bridge adds it as JSON for Antigravity. A same-name server in the Antigravity profile still takes precedence.

### Provider recovery

On confirmed capacity waits, Codex root turns continue until progress or Stop. After 14 minutes without another notice or progress, T3 retries the root in the same thread with only unread steers. If a native child is still working, the retry waits for it. A child that stays silent through a full stall window after the root settles can still end the run. A silent native child fails and wakes its idle parent. Other temporary Codex retries expire after 24 hours without progress. A catalog gap retains recently listed Codex choices for 24 hours. Status timeouts preserve cached choices and warn without blocking known targets. Claude outage recovery excludes delegates, settled threads and pending requests. A Codex compaction loop stops the turn between tools, holds the thread and checks the reloaded context once without running tools before continuing; delegates and failed checks wait for a person, and paused goals stay paused ([compaction-loop](rules.md#compaction-loop)). Explicit thinking-prefix recovery applies only to the failed attempt in the same conversation without resending the prompt.

## Workspace and installation

### Clean up

On web and desktop, **Improve draft > Clean up** corrects the selection or the whole draft in place and never sends it. It also corrects the user's comments inside quotes, review comments and browser annotations. One undo restores text, chips and comments. A run belongs to its thread's draft: it finishes while another thread is open, and waits while a question is open. If the draft was edited or sent meanwhile, it offers **Copy result** instead. A model may add a note, and a full suggestion that applies only when chosen, with a warning when it changes or leaves out something the draft mentions. Settings > Threads > Advanced > **Prompt cleanup** holds the model (default: the text generation model), the instructions, the recent-chat excerpt (on), code protection (on) and the personal dictionary ([prompt-cleanup](rules.md#prompt-cleanup)).

Both mobile composers offer **Clean up** on supported servers. Use Cmd+Option+K on iPad or Ctrl+Alt+K on Android. Add Shift for **Help me write**. Review the note or suggestion, undo the edit or copy a result if the draft changed. The mobile **Prompt cleanup** settings include the model, instructions, recent chat, code protection and the device dictionary.

### Help me write

On web and desktop, **Improve draft > Help me write** has the thread's agent write the next message and put it in the composer. It never sends it. It runs in a hidden side chat on the thread's model, or in a new hidden thread while a draft has no thread, and only for providers that can keep it from changing files (Claude). It can ask up to three questions through the composer's question card, labelled with who asks. The main agent's question comes first, an open card is never swapped, and **Switch** moves between them. A finished message waits for an open question. If the draft was edited or sent meanwhile, it offers **Replace draft** instead. **Refine again** continues the same helper until the draft is sent. A reload picks a running helper up again, and its open question survives a server restart. Helpers are left out of the sidebar, Side chats and mentions, follow their thread's archive and deletion, and appear to agents as `promptHelpers` in `t3_thread_read`. The instructions are in Settings > Threads > Advanced > **Prompt cleanup** ([prompt-helper](rules.md#prompt-helper)).

On both mobile clients, **Help me write** shows activity and a stop control. When both agents have questions, **Switch** changes which one receives the answer. **Skip, use best guess** lets the helper guess unanswered questions and keeps your other answers. Leaving the screen keeps the helper active. Confirming **Discard** on its unsent draft stops it. **Refine again** continues the helper for the draft. A finished result never sends a message on your behalf.

### Personal dictionary

One device-saved word list serves voice input, Clean up and the desktop app's spellcheck. Right-click an underlined word and choose **Add to dictionary**, or edit the list in Settings > Voice or **Prompt cleanup**. It holds up to 100 entries. Aliases are corrected to their term and never count as correctly spelled. Capitalization does not matter to spellcheck. On macOS and Windows, adding or removing a word also changes the system dictionary.

### Folder ownership

Folder lookup distinguishes exact, descendant and ancestor use across projects, tracked roots, tasks and worktrees. Each thread appears once at its closest match. Archived use still counts and deleted use alone does not bind a path. Background auto-pull is limited to projects with a live, unarchived thread updated in the last 24 hours or watching a pull request.

### Shortcuts and files

Projectless shortcuts prefer the last manually selected connected machine supporting scratch work. Navigation preserves in-flight image sends and their destination. Explicit file opens show fresh contents. Chat downloads respect connection read permissions. Effort and speed shortcuts honor supported options and existing bindings.

### Tool output archives

**Settings → Labs → Keep a copy of deleted tool calls** makes upstream's **Delete old tool calls** save each step to a compressed file beside the database before it deletes or shortens it. Both are off by default. Opening a thread puts its deleted steps back for a day, and shortened output opens from its file. Deleting a thread deletes its files. Database backups do not include them.

The older command-line archive moves only long tool output out of the database. It can still view and restore what it saved, also after the step itself was deleted.

### Diagnostics

Connection traces identify clients. Startup stalls, delayed handoffs, repeated failures and slow database operations remain diagnosable across log rotation. Routine tracing and history reads stay bounded.

### Agent settings

Agents with full access can edit fork settings through MCP and service methods, except those that allow spending. That includes the work hook file, thread aliases, the MCP gateway, the Simlock device hosts switch and usage sources. [Protected settings](rules.md#agent-settings)

### Windows tray

With close-to-tray enabled, closing the main window hides it without stopping agents or the server. The tray restores the window or quits the app. Hidden startup survives updates and restarts until reopening. Explicit Quit still exits.

### Provider CLI updates

A provider update that someone starts while the provider is working waits up to 12 hours and starts once the provider is idle. New turns start normally during the wait. A T3 restart ends it. The version is checked again when the update starts. Automatic updates still skip a busy provider.

### Fork updates

Agents use `t3_update` on the machine hosting their thread. `check` reads the desktop app’s last update report (including its check time) or looks up the background service’s current release channel. `install` asks the updater to check its feed and install the update. Launcher acceptance means the update is pending. Stop work and verify the installed version after restart. If the restart interrupts the turn, normal recovery resumes it when enabled and safe. For another machine, ask a thread there.

Fork Nightly versions retain their upstream base and fork revision. Release links follow the configured source. Notes distinguish upstream changes from new or revised fork patches since the previous release. The separate Android fork preserves app data and signing identity across verified APK updates. Installation remains a user choice. Fork installations update only to fork releases, even when switching tracks. [Privilege preservation](rules.md#update-privileges), [release continuity](rules.md#release-continuity)
