# Settings and project overrides

T3 Code separates **device preferences** (saved locally per browser/device, like Appearance and Confirmations) from **server settings** (stored on each environment, like Threads, Worktrees, and Source control).

## Scope and inheritance

Use the **"Applying settings for …"** selector at the top of Settings (web/desktop) or the header filter (mobile) to choose which **environment(s)** and **project** you are editing:

- **All environments**: Bulk-edits every currently connected environment (offline environments keep their values). Controls show **Mixed** where environments disagree. A model is saved only on the environments that have it.
- **Project scope**: Creates a project override for that setting without changing environment defaults. Settings that cannot be overridden appear read-only.
- **Inheritance order**: `Project override` → `Environment setting` → `t3.json` in the repo → `Built-in default`. Leave a setting on **Inherit** to defer to the next tier.
- Click the **layers icon** beside a server setting to inspect its inheritance chain, jump to overriding projects, or **Reset all** back to the environment default.
- Where environments disagree, the same menu groups them by value. **Apply to all** copies a group's value to every other connected environment.
- **Per-project providers**: With a project selected in **Settings → Providers**, toggling a provider enables or disables it for that project only (in either direction). Running turns finish; no new turns start on a disabled provider.

## Pin and archive projects

- **Pin**: Pinned projects sort first in project pickers, the command palette, the sidebar filter, and mobile (`mod+shift+p` on a highlighted row, or **Settings → Projects**).
- **Archive**: Archive finished projects in **Settings → Projects** (mobile: **Settings → Projects → Organize**). Archived projects leave pickers while keeping their threads, settings, and files; unarchive anytime from Settings.
- Pinning or archiving a project that exists on multiple machines requires all of those machines to be connected.

## Project icons and multi-repo projects

- **Icons**: In **Settings → Projects**, set an icon, emoji, monogram, or image (applies across checkouts). Without one, T3 Code generates a two-character monogram (or single CJK character) from the project name.
- **Multiple repositories**: See [Projects with several repositories](./multi-repo-projects.md).

## Worktree settings

Configure worktrees in **Settings → Worktrees** (environment default or project override):

- **Projects inside another repository**: A project folder that sits inside a repository without being committed to it can't start a worktree; T3 Code names that repository's root instead of checking out the whole parent tree. Add the repository root as the project, or run `git init` in the folder and create an initial commit.

- **Branch naming**: Choose a static prefix (default `t3/`), model-selected semantic prefix (`feat/`, `fix/`), or custom instructions. With a static prefix, a thread or task that already has a title gets its branch name from that title. Falls back to the temporary branch name if generation fails or collides.
- **Submodules** (under Advanced): Defaults to recursive checkout; set to **Top level only** or **Skip** (or `"worktreeSubmodules"` in `t3.json`) for repos with heavy nested submodules.
- **Sparse checkout**: Set `"worktreeSparsePatternsPath"` in `t3.json` to a repo-relative file of Git sparse-checkout patterns (non-cone syntax; requires Git 2.35+; enables `extensions.worktreeConfig`). Set Submodules to **Skip** if you don't want submodules initialized under excluded paths.
- **Worktree location** (per machine): Set an absolute path (e.g. `D:\worktrees` or `~/worktrees`) to store new worktrees elsewhere. Existing worktrees stay where they are; cleanup covers both folders.
- **Fast worktree checkout (beta)**: Enable **Settings → Labs → Fast worktree checkout** to start new threads sooner. On Windows and Linux, the worktree is prepared while you type the first message, and deleted after five minutes if you don’t send. On a Mac (Git 2.42+), new worktrees are cloned via APFS copy-on-write from a local cache, except for cross-drive paths, sparse checkouts, or Git LFS/filter repos.

### Storage cleanup

Enable automatic cleanup in **Settings → Worktrees → Cleanup** (off by default; runs on startup, on change, and hourly). Projects can set **Automatic worktree cleanup** to **Inherit**, **Off**, or **Custom**.

- **Triggers**: Inactive days, days after settlement (`0` = next cleanup), merged PRs (including GitHub squash/rebase merges into the default branch), or settled/archived threads with no commits beyond the default branch.
- **Safety**: Active sessions and shared worktrees are never removed. **Keep worktrees with local changes** defaults to **Uncommitted changes** (protects tracked edits and untracked files; removes ignored files like `.env`/build output). Choose **Any local files** (also protects ignored files except `node_modules`) or **Edited tracked files** (protects tracked edits only).
- **Kept worktrees**: When a worktree is due but stays for its local changes, cleanup still deletes what can be reinstalled or rebuilt: Git-ignored `node_modules` folders, and Git-ignored folders that the tool that made them tagged as a cache with `CACHEDIR.TAG` (such as Cargo's `target`). Every other file stays, including `.env`. With **Any local files**, only `node_modules` goes. An ignore rule must name the folder itself: a rule for its contents, such as `node_modules/*`, does not count. Folders that contain a Git repository stay, and so do installs that would free under 50 MB, such as pnpm packages that share disk space with the pnpm store. The thread shows a notice. Your setup script does not run again, so reinstall before you continue.
- **Delete with deleted threads**: Enable **Delete worktrees with deleted threads** to automatically clean up safe worktrees once their last thread is deleted.
- **Scratch folders**: Inactive and settled rules also apply to [no-project scratch folders](./thread-sidebar.md#start-without-a-project) (skipped if they contain a Git repo or enabled scheduled task). Because scratch files aren't in Git, deleted files cannot be recovered.
- **Manual run**: Click **Delete now** in **Settings → Maintenance → Cleanup** to run rules immediately and inspect what was removed, kept, or orphaned (untracked folders are listed but never auto-deleted).
- **Captures and logs**: Browser captures and rotated logs have separate machine-wide retention periods.

## Keep the default branch current

Enable **Settings → Source control & issues → Automatically pull** to fast-forward clean default-branch checkouts from their configured upstream. Skips checkouts with local changes, untracked files, local commits, other branches, or no upstream.

## Scheduled tasks and webhooks

Create and manage scheduled tasks in **Settings → Scheduled tasks** (web, desktop, and mobile).

- **Schedules**: Recurring fixed-time schedules default to the target environment's time zone. Enter an IANA name such as `UTC` or `America/Toronto` in the task's **Time zone** field to use another zone. In `schedule_task`, pass `timeZone` on a fixed-time schedule. **Once** uses your local time zone and runs on reconnect if the environment is offline.
- **Model**: Choose the model and effort for runs that start new threads. Tasks that post into an existing thread use that thread's model. Agents can set `modelSelection` on `schedule_task` or pass `null` to use the project default. **Use the newest … model** follows the model family as new versions appear and updates a task's bound thread too.
- **Destination**: Choose **New thread each run**, **One thread (continue conversation)**, or **One thread (fresh session each run)**. Deleting a target thread deletes tasks bound to it; archiving a target thread causes runs to fail (settle it instead).
- **Delivery** applies when runs continue a conversation in one thread. **Steer or start** is the default for new tasks and reaches an agent that stays in one long turn. It sends the prompt to the active turn if the agent can accept it without interrupting work. It queues the prompt during approvals, questions, compaction, or a queue pause. Choose **Queue** to wait for the current turn to finish and give each prompt its own turn. Both modes start a turn if the thread is idle. Web and desktop show **Queued** while the prompt waits.
- **Quiet runs**: A successful run with no reply (for example, a check that found nothing) moves its thread to Settled without a completion alert, even if the thread was active. The thread stays if, for example, it is pinned, snoozed, has auto-settle turned off for that thread, watches a pull request, or waits on you or on work. If that changes later, the earlier check does not settle it. A thread that stays keeps an earlier result you have not opened marked **Done**. A reply, a failure, or a question works as usual.
- **Controls**: Edit, pause, resume, run now (except webhook tasks), or delete from the list.

### Webhook automations

Choose **On webhook** as a task's schedule to trigger runs from external services (e.g., GitHub PR or CI events). To move a webhook task, edit its destination and pick another thread. Agents can pass `scheduledTaskId` and `threadId` to `schedule_task`. Future deliveries go to the new thread using the same URL and signing secret. A public URL requires a [T3 Connect](./remote-access.md) tunnel; click **Rotate** to invalidate and replace the URL.

- **Prompt placeholders**: Insert `{{body.path}}`, `{{headers.name}}`, `{{query.name}}`, `{{body}}`, or `{{request}}`. Missing values render empty.
- **Untrusted input protection**: Placeholder values are wrapped in `<webhook-data-…>` tags, and `$`/`@`/leading `/` tokens are neutralized so untrusted payloads can't invoke skills or commands.
- A signature identifies the sender service. The payload can still include text from its users, and agents can still read it as prose.
- **Signatures** (web/desktop setup): Enable **Require signature** to verify HMAC signatures (for GitHub, keep `x-hub-signature-256`, hex, and `sha256=` prefix with the same secret and `application/json`).
- **Filters**: Add conditions (using paths without braces, e.g. `headers.x-github-event` equals `pull_request`, or `body.action` is one of `opened, reopened`). All filters must match; non-matching requests are logged as **Filtered**.
- **Deduplication & coalescing**: Set a **Duplicate request key** (e.g. `{{headers.delivery-id}}`; ignores repeats for 7 days) or a **Coalesce key** with a 10–3600s window (default 120s; runs once with the latest payload when the window closes). Coalesced updates are rate-limited to 60/min (`HTTP 429`).
- **Offline delivery**: By default, offline environments return an error. Enable **Settings → Sharing & access → Hold webhooks while offline** to buffer T3 Connect webhooks for up to 24 hours, and optionally set **Skip requests older than** on the task.
- **Debugging**: Open **Deliveries** from a task's menu (web/desktop) to inspect recent payloads and rendered prompts.

### Check scripts

Under **Advanced** in a task's editor on desktop or web, a check script decides
whether each run goes ahead. It is the body of a JavaScript function that runs
on the environment before every run, including manual and webhook runs. Return
`false` to skip the run, or an object such as
`{ run: false, reason: "Usage is high", nextRunAt: "2026-11-14T09:00:00Z" }`.
`prompt` replaces the run's prompt, and `nextRunAt` moves the next run (at least
a minute away), so a task can wait three days instead of one or wake just before
a deadline. `model` picks the model for this run: a model id on the same
provider, such as `"claude-haiku-5-5"`, or
`{ instanceId: "codex", model: "gpt-6-luna", options: { reasoningEffort: "low" } }`
to switch provider, for example when Claude is out of quota. The task keeps its
saved model, but a thread the task posts into stays on the model it was moved
to, as when you switch it yourself. Options you don't name carry over where the
new model offers them. If the script throws, takes longer than 30 seconds, or
names a provider the project has turned off, a model the provider doesn't list
(including before its model list has loaded) or an option the model doesn't
offer, the run fails instead of starting. A skipped run ignores `model`. The
task's last check shows the model a script picked.

For a task that posts into one thread, `compact: true` queues a compaction of
that thread's Claude or Codex conversation just before the run's message, and
`freshSession: true`
starts the run in a fresh session, as **One thread, fresh session each run**
does; `freshSession: false` continues the conversation for a task set to fresh
sessions. Both apply to that run only. A fresh session has nothing to compact,
so `compact` is ignored then, and on other providers. The message still runs
when there was nothing to compact. Runs that start a new thread ignore both.

The script receives `ctx` with the current time, the task, its prompt, `model`
(what this run uses unless the script picks one), `providers` (each enabled
provider with its models, their family, whether each is the newest of it and,
for a retired ID, the model a CLI Proxy hub answers it with, and the CLI Proxy hub
its accounts are under), usage for
every account the environment knows about (5-hour and weekly windows, reset
credits and Codex usage credits, including CLI Proxy accounts), the thread the
task posts into (whether it is running, its latest activity, its context size
and when its Claude prompt cache expires), and the webhook request. A provider
that routes through a CLI Proxy hub has its accounts listed under the hub, so
match them by its `hub.sourceId` rather than by `instanceId`; when the hub's
accounts can't be read, its own reading appears instead, marked
`hubAccountsUnavailable`. `ctx.state` lets a script remember what it reported.
It is saved when the script skips the run or the run's message is sent. If
nothing is sent, because the task's last message is still waiting, the task
changed, the script returned something invalid or the run failed to start, the next check gets the old state and can
report the same thing again. That check comes no later than the task's own
schedule, even if the script asked for a later `nextRunAt`. A script that keeps
its own files should leave them unchanged while `ctx.checkOnly` is true: the
task's last message is still waiting then, so a run would normally send nothing
new. A one-time task skipped without `nextRunAt` does
not run, and editing or pausing a task while its script runs cancels that run. **Examples**
inserts scripts that skip runs while usage is high, run less often when usage
is low, switch to a cheaper model when usage is nearly used up, and keep a
Claude thread's cache warm. **Test script** runs the script once and shows its
decision (including the model it picked), logs and `ctx` without starting a
run or saving state. The task list marks runs a script skipped.

Scripts run with the environment's full access to files, commands and the
network, so editing or testing one requires terminal access to that environment.
An agent in a full-access thread in the default (not plan) mode can set one with `script` on `schedule_task`
(`null` removes it); `list_scheduled_tasks` shows each script's latest check.
Anyone who can see scheduled tasks can read the script and its saved state;
keep secrets out of it. Mobile keeps a task's script when you save the task
there but can't edit it.
