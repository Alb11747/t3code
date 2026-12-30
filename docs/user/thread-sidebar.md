# Working with threads

Use a separate thread for each task. Choose **New worktree** when a task needs its own Git branch and working directory; threads sharing a checkout share its branch, so T3 Code blocks branch switches while one is running.

## Filter the thread list

On web and desktop, open **Projects** beside Search. If you have multiple environments, expand **All environments** and uncheck the ones you want to hide. This also hides their drafts and search results. Check **All environments** to show everything again.

The app remembers your choices on this device. New environments appear by default. If you hide the last environment that contains your selected project, the filter switches to **All projects**. If you uncheck every environment, the app remembers the project and restores it when you select an environment that contains it.

## Start a thread

- **Web and desktop**: **New thread** opens the project picker when you have multiple open projects (unless the sidebar is filtered to one project). `Shift`-click to start in the current project. To reuse an existing worktree, choose **New thread in this worktree** from the branch toolbar.
- **Mobile**: **New thread** uses the current, filtered, or last-opened project. Disable **Settings → General → Use last project** to pick every time.
- **Defaults**: New threads inherit your last model and mode unless the project sets its own model default.

### Start without a project

Threads don't require a project. Pick **No project** (or press `mod+alt+n` on web/desktop) to start a scratch thread in `~/.t3/scratch/<date>-<slug>-<id>`.

- On web and desktop, the shortcut and command palette prefer the last machine you picked if it can still open a scratch thread. You can switch machines before sending.
- Deleting a scratch thread leaves its folder on disk.
- Git branch, worktree, and diff controls are hidden (and scratch threads are unavailable if your T3 data directory itself is inside a Git repo).
- Choose **Turn into project** from the thread menu to make the folder a project in place. To start a repository, choose **Initialize Git** in [Git actions](./source-control.md#show-git-actions).

### Start in the background and multi-model runs

- **Background start** (web/desktop): Press `Cmd+Enter` (macOS) or `Ctrl+Enter` (Windows/Linux) in a new thread to submit it and immediately open another draft with the same workspace mode and base branch.
- **Send and go to next** (web/desktop): Press the same shortcut in an existing idle thread to send and open the next thread in the list. After the last thread, it opens a new thread. If your send shortcut already requires `Cmd/Ctrl+Enter`, add `Shift`.
- **Same prompt, multiple models** (web/desktop, Git projects): `Shift`-click models in a new thread's model picker to select several. Sending starts a separate thread and worktree for each model.

## Move a thread on the same machine

Choose **Move to project…** from an idle thread's menu or the command palette. The thread keeps its conversation and link. The next message runs in the destination project folder. Files stay in the folder where you left them.

If a turn fails because its workspace folder is missing, T3 pauses sending and shows recovery options at the end of the conversation. If you restore the folder yourself, use **Check again** to re-enable sending.

- **Change project folder** opens the folder picker on the thread's machine. Threads that use the project folder pick up the new path. For a thread in a missing worktree, **Choose folder** changes that thread's workspace.
- **Continue without project** moves only this thread to an empty folder managed by T3 Code. Use **Move to project…** when you want to attach it to a project again.

## Sidebar layout and organization

- **Resize or hide** (web/desktop): Drag the sidebar's right edge past its minimum width to hide it; hover the left window edge and click or drag the handle to bring it back.
- **Drop files onto a thread** (web/desktop): Drag files from your computer onto any thread row to open it and attach them to its composer.
- **Pin and reorder**: Pin a thread from its menu or drag threads between **Pinned**, **Active**, and **Settled** (or drag out of **Snoozed** to wake). On mobile, use **Arrange threads** or **Move up / Move down** in the thread menu. Custom order syncs across devices (requires an up-to-date server).
- **Undo** (web/desktop): Unpinning, settling, snoozing, archiving, or discarding a draft shows a 5-second **Undo** toast (`mod+z`).
- **Titles**: Choose **Regenerate title** from a thread's menu, or customize title style in **Settings → Threads → Text generation → Thread title instructions** (global or per-project).

### Working section (beta)

Enabled by default (**Settings → General → Working section**, per device). Unpinned threads that are actively running—or waiting on subagents, watched PRs, or monitors—collapse into a **Working** section below Active, and return to the top of Active when they finish, fail, or need input. Threads in a group (beta) stay with their group in Active or Pinned.

On web and desktop, drag a thread in **Active** to change its position. When a thread returns from **Working**, it goes to the top of **Active**. The other threads keep their order.

### Thread groups (beta)

Enable **Settings → Labs → Thread groups** for each machine. The setting belongs to the machine, so web, desktop, and mobile all follow it. A group keeps threads with a shared goal together in the sidebar. Its threads can be in different projects and on different machines.

**Add to group** and **Move to group** hide a group once all its threads are settled. Reopen a thread to list the group again. Typing a listed group's name joins it. Typing a settled group's name creates a separate group.

- **Add threads** (web/desktop): Open a thread's sidebar menu and choose **Add to group…**. When the menu has more organize actions, it is under **Organize**. In the dialog, pick a group, or type a name and click **Create group**. **Remove from group** takes a thread out.
- **Add threads** (mobile): Long press a thread and open **More** (iOS) or **More → Organize** (Android). **Add to group** lists the groups to join and **New group…**, which asks for a name. When there is no group to join, **Add to group…** asks for a name right away. For a thread already in a group, **More → Group** (iOS) lists the other groups, **New group…**, and **Remove from group**; on Android, **Move to group** and **Remove from group** show.
- **Add several threads** (web/desktop): Select the threads and right-click one of them. Choose **Add to group**, then pick a group or **New group…**. When there is no group to join, **Add to group…** opens the same dialog. In both menus, **Add** becomes **Move** when the thread, or any selected thread, is already in a group.
- **Start a thread in a group**: Choose **New thread in group** in the group's **⋯** menu. It opens a draft that joins the group when you send it. When the group's threads are in more than one project or on more than one machine, pick where the thread starts. The draft is separate from the project's normal new-thread draft.
- **Drag** (web/desktop): In **Pinned** and **Active**, drop a thread on a group's heading or between its threads to add it. Drag a thread out of the group to remove it. Drag the heading to move the whole group. In **Active**, groups list above ungrouped threads.
- **Threads an agent starts**: When a thread starts another thread, the new thread joins its group. If the first thread has no group, both join a new group named after it. This also applies to a thread started on a linked machine when both machines have the setting on. A fork joins the group of the thread you forked, and a thread with no group joins a new group with its first fork. Subagents, side chats, delegated tasks, and workflow steps do not join groups, and a thread one of them starts gets no new group. A thread you take out of a group stays out. If you take the first thread out, the next thread it starts joins a new group with it.
- **Ask an agent**: Agents can read each thread's group and add or remove threads, on this machine and on linked machines. Ask one to organize your threads, or schedule a task that keeps them organized. Agents can also choose an icon for a group.
- **What each row shows**: On web and desktop, grouped rows follow your sidebar row settings and show the provider icon without the model name. On mobile, rows show only the details that differ between the group's threads.
- **Collapse a group**: Click or tap its heading. Groups in **Snoozed** and **Settled** start collapsed. On web and desktop, a collapsed group shows its most urgent thread status in place of the count. Mobile shows a status dot. Working and waiting threads take priority over unread results. The thread you have open stays visible. Each device remembers which groups you opened or closed.
- **Act on the group**: Right-click the group's heading or open its **⋯** menu (web/desktop), or long press the heading or tap its **⋯** (mobile). It ungroups the group's threads, or opens **Edit group** to change its name and icon. Pin, settle, reopen, snooze, and wake act on the threads under that heading. **Unpin group** in **Pinned** unpins every pinned thread in the group, also threads in other projects and snoozed threads. Snoozed threads stay snoozed. A group with threads in more than one section has a heading in each. Each thread still has its own menu and hover controls. **Settled** lists a large group one page at a time: a count such as **10+** means more of the group's settled threads are below **Show more**.
- **Order**: A group stays in place while its threads run, ask for input, or finish, also with the **Working** section on. The first thread in the group lists first, and new threads join below the others. Snoozed and settled threads stay in their sections.
- **Snoozed groups**: A thread you add to a group whose open threads on that machine are all snoozed is snoozed with them, until the latest wake time set when it joins. Settled and archived threads do not count, and a thread that waits on you stays awake.

While the setting is off for a machine, its threads list as normal threads on every device, and its agents cannot see or change groups. The threads keep their groups, which show again when you turn the setting on. A group with threads on several machines shows only the threads from machines that have it on.

Mobile cannot drag threads or add several selected threads to a group; use web or desktop for those. Threads on a machine with an older server cannot join a group until you update it. Rename and ungroup do not reach archived threads, or older settled threads this device has not loaded.

### Group threads by project (beta)

Enable **Settings → Labs → Boring sidebar (group by project)** on web, desktop, or mobile (per device) to group active threads into collapsible project folders. Pinned threads stay above; Snoozed and Settled stay below. In this mode, the Working section and active thread reordering are disabled (dragging a thread onto the composer on web/desktop still works). On web and desktop, drop a thread on another project's folder to open **Move to project…** with that project first.

On web and desktop, set **Settings → General → Project order** to **Manual**, then drag a project heading onto another heading to move the folder and its threads. Pinned projects stay above unpinned projects.

### Group threads under a coordinator

Ask an agent to set a thread’s `reportTo` to the coordinator’s thread link. The reporting thread appears under its coordinator in the sidebar when both threads are in the current view.

Choose how automatic reports reach the coordinator with `reportOn`.

- **never** keeps the sidebar relationship and sends only hold and stall notices.
- **fyi** is the default. Ordinary turn results wait in the coordinator’s agent inbox for its next turn. When results and FYIs from the same thread arrive together, the coordinator sees one report with the counts and the latest result preview. Delivered reports and FYI messages appear before the prompt that receives them. Adjacent reports and FYI messages share a collapsible group in the chat. Expand a combined report to read each prompt alongside its result or earlier preview, or open its source thread to see every turn. Expand an FYI to read the full message. Marking the reporting thread **Settled**, manually or automatically, or interrupting it wakes the coordinator.
- **settle** wakes the coordinator with a turn report when the reporting thread has no more work ready to run.
- **turn** wakes the coordinator after each turn.

Holds and stalls wake the coordinator in every mode. Failures and requests for input do so in **fyi**, **settle**, and **turn**. A direct message uses its chosen send mode.

### Let a thread review other threads

A reviewer can follow several threads without becoming their coordinator. In web or desktop thread details, choose **Subscribe to reports** and pick a thread on the same environment, or ask an agent to subscribe the reviewer to it.

Each finished turn then arrives as a short report. Reports wait for the reviewer’s next turn. Choose a time, such as **Within 1 h**, to start one turn for all of them that long after the oldest one; a new time applies to later reports. The reviewer speaks up only when it finds a problem.

A snoozed reviewer waits until its snooze ends, and a settled one until you reopen it. A source shown as **Blocked** sends nothing, for example because it is archived or has broader permissions than the reviewer. Its unread reports are dropped too.

## Keep a thread's context current

Choose **Context note…** from a thread's menu, or search for it in the web or desktop
command palette, to describe the thread's current role. Agents see the Markdown note,
its author, and its edit time when reading the thread or following an attached thread.

By default, the note appears before the starting messages. Choose **Instead of the
starting messages** to replace that opening preview. The original conversation stays
readable. Saving a note does not send a message to the thread's agent. Open the same
editor to change or remove it.

Notes are a fork feature. Upstream T3 Code can ignore them and may discard them when
saving thread metadata or rebuilding its database views.

## Settle, snooze, and archive

| Action      | When to use          | Effect                                                                                                                                         |
| ----------- | -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| **Settle**  | Task is done for now | Moves to **Settled**; stays searchable; any new message reactivates it. Closes idle terminals (and stops actions with `stopOnSettle: true`).   |
| **Snooze**  | Defer until later    | Hides until wake time (thread keeps working in the background). Wakes early on approvals, questions, errors, or new messages.                  |
| **Archive** | Out of the way       | Leaves sidebar and search; lives in **Settings → Archive**. Refuses new messages (including from agents and scheduled tasks) until unarchived. |

> Tip: If a scheduled task targets a thread, settle it instead of archiving—archiving causes scheduled runs to fail.

### Settlement rules and hooks

- **Automatic settlement** runs even while your apps are closed. By default, the server settles a thread after 7 days of inactivity or when [its PR](#link-a-pull-request) merges or closes. Active work, pending questions or approvals, and background work the agent is waiting for block automatic settlement. A subagent's thread also stays open while a background command that T3 Code is tracking still runs, until the subagent's session ends or its parent thread on the same machine is settled, archived, or deleted. If the parent thread is on a linked machine, closing it does not affect this: the subagent's thread stays open until the command or session ends, or you settle it. Configure rules in **Settings → Threads** (per environment or **All environments**), including **Keep threads with a PR**. When an agent merges a PR or is woken by its merge or close, it can keep the thread open if work or a question for you is left.
- **Per-thread override**: Click the thread's title above the chat, or open its sidebar menu → **Thread settings**, then choose **Auto-settle behavior**. **Never** exempts the thread and **Follow settings** restores the environment's rules. **When done** settles the thread as soon as its turn finishes successfully, even if the environment rules are off. Pending questions, background work the agent is waiting on, snoozes, and pins also hold it in place. Un-settle the thread to keep it out until its next turn.
- **Needs you**: An agent can mark its thread when something waits on you. The thread stays open with a **Needs you** badge, and web and desktop send one **Input needed** notification. If the agent gives a deadline, the badge shows the time left, then **Overdue**. The agent clears the mark once it is handled. Settling the thread or picking an auto-settle behavior clears it too. The auto-settle behavior stays as it was.
- **Drag-to-settle** (web/desktop): Press and drag down/up from a thread's **Settle**, **Un-settle**, or **Wake** button to act on a contiguous range (`Esc` cancels).
- **Offline settle/snooze**: Queues locally (**Pending** / **Waiting to sync**) and syncs on reconnect; remote changes take precedence if the thread changed in the meantime.
- **Worktree cleanup on settle**: Enable **Run in the thread's worktree when the thread settles** on a project action (or `"runOnSettle": true` in `t3.json`), e.g. `cargo clean`, to reclaim disk space automatically in worktree threads.

![Dragging down from one thread's Settle button selects the threads below it; releasing settles all of them and the Settled count goes up](./images/drag-to-settle.webp)

### Snooze options

Customize presets in **Settings → Threads → Snooze options** (durations like `3 hours` or times like `9:00 PM tomorrow`), or pick **Snooze → Custom…** for an exact date/time or duration. **Snooze → Indefinitely** keeps a thread snoozed until you wake it (it still wakes early on approvals, questions, errors, or new messages). Choose **Wake now** to bring a thread back early.

When the account the thread last used reports a 5-hour and a weekly limit, the
**Snooze** menu offers **Until usage resets (5h)** and **Until usage resets (Weekly)**,
which wake the thread when that limit resets on that account. Behind a CLIProxyAPI hub
running the quota router, that is the account the router has the conversation on. On
mobile, choose **Until usage resets**, then the limit.

Accounts that report neither limit get one **Until usage resets**, which wakes the
thread when its account gets quota back: once every blocking limit resets, or at the
next reset if it has quota left. Behind the quota router, the time is the reset of the
account the router will route the thread to. Other hubs, or several hubs serving the
same provider, use the soonest reset among their accounts for that provider.
Selecting several threads snoozes each one until its own account's reset.

## Link a pull request

The server automatically links open PRs matching an unsettled thread's branch. On web/desktop, right-click any PR link in a thread and choose **Link to thread** or **Unlink from thread** to override it.

Merging or closing a PR can settle the thread if you opened it there, checked it out there, or linked it yourself. This also applies to other PRs in the same stack. While any linked PR is open, merging or closing another PR cannot settle the thread.

An agent can also designate a PR for review when it launches a dedicated thread. That PR can settle the review thread even in a separate worktree. A fork keeps the PR link but loses the review designation. Asking for a review in an existing thread or having the agent link a PR for context doesn’t give it that designation.

## Find and reference work

- **Command palette** (`Cmd/Ctrl+K`): Searches threads across connected environments by title, branch, PR, project, and message contents (use `"exact phrase"` for exact matches). On mobile, use the thread list search (or `Cmd+K` on iPad with a keyboard).
- **Copy reference**: Copies the linked PR URL if one exists, otherwise a thread link that pastes into any composer as a thread chip. Use **Copy link** in the thread menu (or **Copy thread** on mobile) to force a thread link, or **Copy other → Thread ID** for scripts and the `t3` CLI.

## Usage limits, subagents, and thread details

### Usage limits

**Limited** means the provider stopped on a usage or rate limit. The conversation
keeps the provider's explanation. Retry after the limit resets, or switch to
another provider instance.
Codex instead keeps retrying model capacity, rate-limit, server, and connection
failures, and usage limits with no known reset time, waiting up to 3 minutes
between tries, with some randomness so many threads don't retry at once; the
conversation shows the retry, and **Stop** cancels it.
Claude also retries temporary API overloads, server errors, and connection
failures with a backoff of up to 3 minutes. The retry row shows its progress,
and **Stop** cancels it; usage limits still follow the reset handling below.
Press **Resume** in an empty composer to continue a limited
or interrupted turn manually, or send a message if the provider cannot resume.
Queued messages stay saved while the limit blocks the thread. They run after
the continuation finishes. If the queue was held by a restart, resume it then.

When the provider reports a reset time, choose **Resume at reset** to schedule a
continuation. You can cancel it from the thread. Enable **Resume after
usage limits** in **Settings → Threads** to schedule limit stops by default.
The environment must be running when the reset arrives; it resumes overdue
continuations after a restart. Stopping the thread, sending a new message,
archiving, or settling it prevents a pending continuation from starting.

If the provider refuses a scheduled resume without giving a new reset time, T3 Code retries after 2, 5, and 15 minutes. Choose **Cancel auto-resume** or stop the thread to cancel the next retry.

Choose **Snooze until reset** to hide the thread until its allowance returns.
Snooze and auto-resume are independent: snooze alone wakes the thread without
sending a message; enabling both wakes and continues it. **Wake now** cancels
the snooze. Enable **Snooze until limits reset** in thread behavior settings to
snooze limit stops by default. Providers without a reset time offer manual
retry and the normal snooze choices.

If your Claude traffic goes through a CLIProxyAPI usage limit source with a quota
router, the router can make a turn wait before its account runs out, for example to
leave room for more important threads. A **Stalled** turn keeps its prompt cache warm
while it waits. A **Held** turn's cache is cold or can't be refreshed. The banner above the
composer says why it waits and when the limit resets. **Priority** in a thread's menu makes it
go first when Claude usage is short. For Codex it lifts the limits on agent-started work.

**Run now** sends the turn at once and keeps the thread running until that reset. Open
the arrow beside it (**Run now options** in the mobile app) to pick another end, to stop at a share of the account's usage, or
to let priority threads go first. The account's own limit still applies. If the account
runs out while Run now is on, the thread can move to another account, which writes its
context again. The banner then shows **Run now is on**, and **Turn off** ends it. On web and desktop, **Change…** sets
another end or limit without turning it off first. Between turns, turn it off in the hub's [Routing section](./usage.md#choose-a-threads-account).
A thread on an account at 100% says **Usage limit reached** and offers no **Run now**,
because only a reset or another account helps.

**Switch account…** opens the account picker and sends the whole conversation to the
account you choose. The menu beside it has more:

- **Compact** stops the turn, compacts, and continues.
- **Compact and switch** compacts a long conversation on the warm account, then
  continues on the one you choose, which writes only the summary. If the thread can no
  longer compact first, for example because its cache has gone cold, it stays put and
  tells you to switch instead.
- **Snooze until reset** hides the thread while the turn keeps waiting.
- **Pause until reset** ends the turn as a usage limit and continues it at the reset,
  even when **Resume after usage limits** is off.

### Agents and thread details

- **Subagents**: Follow delegated work in the conversation or tap the agent count beside the collapsed work duration on mobile. On web and desktop, you can also use **Lineage** or the right panel's **Subagents** tab. With proactive panels enabled, the tab opens automatically when a new subagent starts. After you dismiss it, it stays closed until another subagent starts or you reopen it. Stopping a parent thread also stops its delegated subagents. Subagents started internally by the provider are read-only. Message the parent thread instead.
- **Running dev servers** (web/desktop): The thread details card lists local servers started by the thread's terminals or Claude agent with their ports. Click one to open it in the browser panel, or **Stop** to end it (macOS/Linux only).
- **Customize thread details**: Right-click the thread details card or open **Settings → Appearance → Thread details** to show or hide rows. [Git actions](./source-control.md#show-git-actions) is hidden by default on web and desktop.

## Give a thread a stable name

In the fork, you or an agent with full access can add `threadAliases` to the server's `settings.json`, for example:

```json
{
  "threadAliases": {
    "@coordinator": "<full thread ID>"
  }
}
```

An agent can use `@coordinator` as the `threadId` in `t3_thread_send`, or set `bindToAlias` on a scheduled task. Update the mapping when another thread takes over. Each scheduled occurrence resolves the current target and requires a thread in the task's project that runs within its permission limits. A message that already has a delivery receipt keeps its original target on retry.

## Open a thread beside the one you are in

On web and desktop, clicking a subagent, a side chat, or a [thread on a linked machine](./remote-access.md#read-a-linked-machines-threads) opens it in the main view by default.

![The right panel, highlighted, open beside a thread. Its + button opens a new tab: Browser, Terminal, Files, Diff, Pull request, Linked items, Device, or Side chat](./images/right-panel.webp)

- Hold `Cmd`/`Ctrl` while clicking (or middle-click) to open in the side panel. On the keyboard, use `Enter` and `Cmd`/`Ctrl` + `Enter` to choose the two destinations.
- Choose **Side panel** in **Settings → Chat → Open subagents and side chats in** to swap the two destinations.
- From a right-panel tab, choose **Open in main view** to move it. Side chats and subagents you delegated have a composer. Read-only linked threads offer **Connect to interact**.
- On mobile, they open in the inspector where available, or full screen otherwise.

## Pop a thread out into its own window (beta)

In the desktop app, enable **Settings → Labs → Thread pop-out windows**. Then choose **Pop out into window** from the thread's title menu, its right-click menu in the sidebar, or the command palette. You can also bind a key to `thread.popout`. The thread opens in its own window, so you can keep it on another screen while you work in the main window.

- A pop-out shows one thread with its thread details, terminal, and right panel. Files, diffs, pull requests, and commands you open or run there stay in that window. It has no thread list.
- To bring a thread back, choose **Return to main window** from the pop-out's title menu, or **Bring back here** in the main window. Closing the pop-out also returns the thread, and leaves the main window where it is. A running turn and open terminals continue.
- When you follow a link to another thread from a pop-out, its own window comes forward if it has one. Otherwise, the thread opens in the main window. A quote takes you to the quoted text in the window that shows it.
- New threads, Settings, and the command palette open in the main window. The pop-out stays open.
- A browser tab that the desktop app hosts stays in the main window. Its tab in the pop-out offers **Return to main window to view browser**. Side chats and other threads opened as right-panel tabs show again when the thread returns.
- Pop-outs close with the main window.

## Side chats

Ask a quick side question about a thread without polluting its history. A side chat starts with the parent thread's context, folder, model, and permissions while the parent keeps working.

- **Start** (web/desktop): Send `/side <question>` or `/btw <question>`, or choose **Side chat** from the right panel's **+** menu.
- **Ask about a passage** (web/desktop): Select text in an assistant message or an HTML preview in the chat and click **Ask in side chat**. A new side chat opens with the selection quoted in its composer. Nothing is sent until you send it, and the parent thread's draft stays as it is. The action shows once the thread's worktree is set up, and needs a server that supports side chats.
- Side chats stay in their original project. To continue in another project, choose **Fork from this response** under a reply, then move the new thread. On web and desktop, **Context from** links back to the thread that supplied the side chat's context.
- **Find later**: Listed under **Side chats** in thread details (web/desktop) or above the composer (mobile); hidden from the main sidebar.
- **Bring results back**: Click **Add to chat** in the side chat, or `@`-mention its title in the parent composer (not readable by external OpenCode servers).
- **Lifecycle**: Closing an unused side chat deletes it. Deleting or archiving the parent thread deletes or archives its side chats.
