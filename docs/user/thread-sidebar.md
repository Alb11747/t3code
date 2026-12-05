# Working with threads

Use a separate thread for each task. Choose **New worktree** when a task needs its own Git branch and working directory; threads sharing a checkout share its branch, so T3 Code blocks branch switches while one is running.

## Start a thread

- **Web and desktop**: **New thread** opens the project picker when you have multiple open projects (unless the sidebar is filtered to one project). `Shift`-click to start in the current project. To reuse an existing worktree, choose **New thread in this worktree** from the branch toolbar.
- **Mobile**: **New thread** uses the current, filtered, or last-opened project. Disable **Settings → General → Use last project** to pick every time.
- **Defaults**: New threads inherit your last model and mode unless the project sets its own model default.

### Start without a project

Threads don't require a project. Pick **No project** (or press `mod+alt+n` on web/desktop) to start a scratch thread in `~/.t3/scratch/<date>-<slug>-<id>`.

- On web and desktop, the shortcut and command palette prefer the last machine you picked if it can still open a scratch thread. You can switch machines before sending.
- Deleting a scratch thread leaves its folder on disk.
- Git branch, worktree, and diff controls are hidden (and scratch threads are unavailable if your T3 data directory itself is inside a Git repo).
- Choose **Turn into project** from the thread menu to promote the folder into a real project in place, then **Initialize Git** if needed.

### Start in the background and multi-model runs

- **Background start** (web/desktop): Press `Cmd+Enter` (macOS) or `Ctrl+Enter` (Windows/Linux) in a new thread to submit it and immediately open another draft with the same workspace mode and base branch.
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

Enabled by default (**Settings → General → Working section**, per device). Unpinned threads that are actively running—or waiting on subagents, watched PRs, or monitors—collapse into a **Working** section below Active, and return to the top of Active when they finish, fail, or need input.

While enabled, Active is sorted by most recent return (manual reordering is paused until you turn it off).

### Group threads by project (beta)

Enable **Settings → Labs → Boring sidebar (group by project)** on web/desktop (per device) to group active threads into collapsible project folders. Pinned threads stay above; Snoozed and Settled stay below. In this mode, the Working section and sidebar drag-reordering are disabled (dragging a thread onto the composer still works).

### Group threads under a coordinator

Ask an agent to set a thread’s `reportTo` to the coordinator’s thread link. The reporting thread appears under its coordinator in the sidebar when both threads are in the current view. Use `reportOn: "never"` to group the thread and receive only quota-router wait notices.

Choose how automatic reports reach the coordinator with `reportOn`.

- **never** keeps the sidebar relationship and sends only quota-router wait notices.
- **fyi** is the default. Ordinary turn results wait in the coordinator’s agent inbox for its next turn. When results and FYIs from the same thread arrive together, the coordinator sees one report with the counts and the latest result preview. Delivered reports and FYI messages appear before the prompt that receives them. Adjacent reports and FYI messages share a collapsible group in the chat. Expand a combined report to read each prompt alongside its result or earlier preview, or open its source thread to see every turn. Expand an FYI to read the full message. Marking the reporting thread **Settled**, manually or automatically, or interrupting it wakes the coordinator.
- **settle** wakes the coordinator with a turn report when the reporting thread has no more work ready to run.
- **turn** wakes the coordinator after each turn.

Failures and requests for input wake the coordinator in the three reporting modes. Quota-router holds and stalls wake the reporting owner in every mode, including **Never**, or the parent of a delegated thread without a reporting owner. A direct message uses its chosen send mode.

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

- **Automatic settlement**: By default, environments settle threads after 7 days of inactivity or when their linked PR merges/closes (even while your apps are closed). Active work, pending questions/approvals, and waited-on background work block auto-settlement. Configure rules in **Settings → Threads** (per environment or **All environments**), including **Keep threads with a PR**.
- **Per-thread override**: Open a thread's menu → **Auto-settle behavior**. **Never** exempts the thread and **Follow settings** restores the environment's rules. **When done** settles the thread as soon as its turn finishes successfully, even if the environment rules are off. Pending questions, background work the agent is waiting on, snoozes, and pins also hold it in place. Un-settle the thread to keep it out until its next turn.
- **Drag-to-settle** (web/desktop): Press and drag down/up from a thread's **Settle**, **Un-settle**, or **Wake** button to act on a contiguous range (`Esc` cancels).
- **Offline settle/snooze**: Queues locally (**Pending** / **Waiting to sync**) and syncs on reconnect; remote changes take precedence if the thread changed in the meantime.
- **Worktree cleanup on settle**: Enable **Run in the thread's worktree when the thread settles** on a project action (or `"runOnSettle": true` in `t3.json`), e.g. `cargo clean`, to reclaim disk space automatically in worktree threads.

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

The server automatically links open PRs matching an unsettled thread's branch. On web/desktop, right-click any PR link in a thread and choose **Link to thread** or **Unlink from thread** to override it. Linked PRs participate in auto-settlement.

## Find and reference work

- **Command palette** (`Cmd/Ctrl+K`): Searches threads across connected environments by title, branch, PR, project, and message contents (use `"exact phrase"` for exact matches). On mobile, use the thread list search (or `Cmd+K` on iPad with a keyboard).
- **Copy reference**: Copies the linked PR URL if one exists, otherwise a thread link that pastes into any composer as a thread chip. Use **Copy → Thread** (or **Copy thread** on mobile) to force a thread link, or **Thread ID** for scripts and the `t3` CLI.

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

Choose **Snooze until reset** to hide the thread until its allowance returns.
Snooze and auto-resume are independent: snooze alone wakes the thread without
sending a message; enabling both wakes and continues it. **Wake now** cancels
the snooze. Enable **Snooze until limits reset** in thread behavior settings to
snooze limit stops by default. Providers without a reset time offer manual
retry and the normal snooze choices.

When a CLIProxyAPI quota router makes a Claude turn wait, T3 Code shows **Stalled** while the router keeps the prompt cache warm, **Waiting** while a warm cache has no refresh scheduled, and **Held** once the cache is cold. The banner names the reason, which can include a usage reserve, a short-session cap, pacing, or a chosen account. The router can forward a request about once an hour to keep a warm cache alive. If a warm cache cannot be refreshed, wait for it to go cold or switch to an account with quota. Where the router can override its policy and the account can run the request, **Run now** sends the waiting request now, for 30 minutes or until the reset (older quota routers offer **Run until reset**). On a stall whose account can compact, **Compact** stops the turn, compacts, and
continues, so the smaller conversation can move to an account with quota.
For a long conversation, **Compact and switch** picks that account: it compacts
on the warm account, then continues on the one you chose, which writes only the
summary. **Switch account** instead sends the whole conversation to the new
account. If the thread can no longer compact first, for example because its
cache has gone cold, it stays put and tells you to switch instead.
When available, **Snooze until reset** hides the thread while the wait continues. **Pause until
reset** stops the turn as a usage limit and continues it at the reset, even when
**Resume after usage limits** is off.

### Agents and thread details

- **Subagents**: Follow delegated work from the conversation card or **Agents**. Stopping a parent thread also stops its delegated subagents. Subagents started internally by the provider are read-only; message the parent thread instead.
- **Running dev servers** (web/desktop): The thread details card lists local servers started by the thread's terminals or Claude agent with their ports. Click one to open it in the browser panel, or **Stop** to end it (macOS/Linux only).
- **Customize thread details**: Right-click the thread details card or open **Settings → Appearance → Thread details** to show/hide rows.

## Give a thread a stable name

In the fork, a host owner can add `threadAliases` to the server's `settings.json`, for example:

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

- Hold `Cmd`/`Ctrl` while clicking (or middle-click) to open in the side panel. On the keyboard, use `Enter` and `Cmd`/`Ctrl` + `Enter` to choose the two destinations.
- Choose **Side panel** in **Settings → Chat → Open subagents and side chats in** to swap the two destinations.
- From a right-panel tab, choose **Open in main view** to move it. Side chats and subagents you delegated have a composer. Read-only linked threads offer **Connect to interact**.
- On mobile, they open in the inspector where available, or full screen otherwise.

## Side chats

Ask a quick side question about a thread without polluting its history. A side chat starts with the parent thread's context, folder, model, and permissions while the parent keeps working.

- **Start** (web/desktop): Send `/side <question>` or `/btw <question>`, or choose **Side chat** from the right panel's **+** menu.
- **Find later**: Listed under **Side chats** in thread details (web/desktop) or above the composer (mobile); hidden from the main sidebar.
- **Bring results back**: Click **Add to chat** in the side chat, or `@`-mention its title in the parent composer (not readable by external OpenCode servers).
- **Lifecycle**: Closing an unused side chat deletes it. Deleting or archiving the parent thread deletes or archives its side chats.
