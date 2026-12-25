# Claude

T3 Code drives your Claude Code installation, login, skills, and plugins.

## Set up Claude Code

Click **Set up** next to Claude Code on the Welcome page, or open Claude Code in **Settings → Providers**. T3 Code installs Claude Code with Anthropic's installer if it is missing, then starts Claude Code's own sign-in.

- Sign-in happens at claude.ai in your browser. T3 Code never asks for your Claude password.
- **Another device**: claude.ai shows a code after you sign in. Paste it into T3 Code.
- **Sign-in method**: Choose **Claude subscription** or **Anthropic Console**.
- You can still run `claude auth login` yourself, or choose **Do it in a terminal instead**. See [provider setup](./install.md#providers).

## Multiple accounts and presets

Isolate separate Claude accounts or router presets with distinct `CLAUDE_CONFIG_DIR` directories:

```bash
mkdir -p ~/.claude_personal
CLAUDE_CONFIG_DIR=~/.claude_personal claude auth login
```

Add a second Claude instance with **Add provider** in **Settings → Providers**, pointing **CLAUDE_CONFIG_DIR path** to `~/.claude_personal` (leave empty for the default directory). Always use `CLAUDE_CONFIG_DIR` rather than `HOME` so system keychain paths stay intact.

- Existing threads can only switch between Claude instances sharing the same config directory.
- Put API keys and endpoint overrides in **Environment variables** (not **Launch arguments**).
- Paths in `--settings` and `--append-system-prompt-file` expand `~` to the server's home directory; other relative paths resolve from the thread's workspace.

## Compact long conversations

- **Compaction limits** in **Settings → Providers → Advanced** decide how large a thread's context may get, on Claude and Codex. Each rule covers the threads you choose by type, provider, model or project, and can set three sizes:
  - **Reminder** tells the agent its context is large. Nothing is compacted.
  - **Auto-compact** compacts the thread once the agent has ended its turn. Messages you queued wait for it and then run.
  - **Provider limit** is where Claude Code or Codex compacts by itself, even in the middle of a turn. Keep it above **Auto-compact**.

  For each size, the rule that describes a thread most closely wins. Threads marked **Priority** and threads that report to another thread start with 200,000, 300,000 and 400,000 tokens. Other threads only get the reminder. Agents can set the limits of a single thread, and thread details show the ones in effect. Some models compact by themselves before 300,000 tokens. Thread details warn about it, and a rule for that model with a lower **Auto-compact** size fixes it.

  A provider limit from a rule replaces **Auto-compact after** in a Claude instance and `model_auto_compact_token_limit` in Codex's own configuration, also the one threads marked **Priority** and threads that report to another thread start with.

- **Auto-compact threshold**: Without a provider limit, set **Auto-compact after** (`100000`–`1000000` tokens) in the Claude instance settings to trigger summarization earlier without changing the model's context window.
- **Background compaction** in **Settings → Labs** lets T3 prepare a summary on a copy of the conversation. Each summary [counts toward Claude usage](https://code.claude.com/docs/en/settings-reference#precomputecompactionenabled), even if you never use it. Set `"precomputeCompactionEnabled": false` in Claude's settings to skip background summaries while keeping automatic and manual compaction. While a server the agent started is running, such as a dev server or a database, Claude compacts the conversation in place, because switching to the copy would stop that server.
- **Manual compaction**: Send `/compact` in chat.

**Compact idle threads** in **Settings > Providers > Advanced** chooses when
to compact. Each Claude provider's settings can override the timing.

- **Never** skips idle compaction and Claude's resume prompt. **Auto-compact after**
  still applies, and you can still compact by hand.
- **When you return** shows a **Compact** chip next to Send for a long conversation once its prompt cache expires. Click it to switch to **Keep** if you want the full history.
- **Before the cache expires** compacts an idle thread shortly before its prompt
  cache expires, while the history is still cached. This is the default.

With **Before the cache expires**, a scheduled task that continues the same
thread counts as a wake: when its next run comes after the cache expires and the
thread is above the waiting-thread minimum below, the thread compacts before the
cache expires, while the history is still cached. A task with a check script often
starts nothing, so the thread also compacts when that task's next check comes first.
**When you return** and **Never** don't compact ahead of scheduled runs.

Before the cache expires, how large a thread must be depends on how likely you are
to come back to it. Each group has its own switch and minimum context size. Left
empty, the field shows where compacting starts to save weekly usage for each
model, such as "Opus 143k · Fable 144k". Other models use the Opus minimum as a
placeholder. Enter a number to set one minimum for all models, or clear the
field to restore the computed values.

- **Compact waiting threads** (114,000 tokens on Opus and 115,000 on Fable) covers
  threads with a wake signal, including
  a watched pull request or issue, awaited subagents or background work, or a
  scheduled task targeting the thread, including enabled webhooks. It also covers
  threads marked **Needs you** and threads waiting on a machine link, a question
  you can answer in a new message, a guest message, or approval to implement a
  proposed plan. This holds even when the thread is settled.
- **Compact open threads** (143,000 tokens on Opus and 144,000 on Fable) covers other
  unsettled threads.
- **Compact settled threads** (509,000 tokens on Opus and 510,000 on Fable) is off by
  default. Turn it on if you often reopen settled threads. Compacting one keeps it settled.
  A settled thread whose last answer lists work as **NOT DONE** counts as an open thread.

The computed minimums come from `idleCompactionCosts` in `settings.json`: weekly
usage percent on Pro per million tokens of 1-hour cache writes, cache reads and output for
each model (`models.opus`, `models.fable`), the summary size (`summaryTokens`), the size a
thread resumes with after compacting (`compactedContextTokens`), and how likely each
group's threads are used again (`returnRates`). To override a model, provide all
three rates (`cacheWrite`, `cacheRead`, `output`). The defaults are rounded from
CLIProxyQuotaRouter's 2026-12-04 pooled usage fit. Plan multiples scale all three
rates equally, so the computed minimum is the same across plans.
A thread compacts when the chance it is used again, times the cache write that
compacting saves, outweighs reading the context and writing the summary now. A
thread that keeps working also reaches its next compaction later after compacting,
so the minimum falls for threads that compact early. Each thread uses the size it
last compacted at (ignoring compactions before a cache expired), else its own
auto-compact limit, else 1,000,000 tokens. The minimums shown in settings and above
are for a thread that compacts at 1,000,000 tokens; one that compacts at 140,000
waits for 89,000 tokens on Opus.

Before the cache expires, the compaction appears in the thread as a `/compact`
turn sent by T3 Code. If the window is missed, such as when you choose this after
the cache has expired or the server restarts before compaction runs, it falls back
to **When you return**. Switch the chip to **Keep** to keep the full history for
that message. A scheduled task or snooze that wakes the thread before the cache
expires takes priority because the cache is still warm. A turn waiting for a live
answer, approval, or secret must finish before the thread can compact. **Compact
snoozed threads**, shown with these switches, includes snoozed threads and
counts a snooze as a wake. A Claude provider set to **Before the cache expires**
uses the same switches.

To choose for one thread, use **Compact before cache expires** in the thread's
menu: **Always** compacts it before the cache expires while idle, from the waiting
threads minimum and even when the setting is **When you return** or its group is
off, and **Never** skips it. **This time only**
compacts it once, if nobody replies before the cache expires, then goes back to
the thread's choice; any new turn cancels it. Agents can set the same options, so
you can ask them in your project instructions to mark their thread this way when
they end a turn waiting on you with a large context. An agent can also compact
its own thread once its current turn ends and then continue it with a message.

## Steering, usage limits, and tasks

- **Steering**: Messages go to Claude's native queue by default and show as unread until Claude finishes the active tools and reads them. Select **Steer delivery → At tool boundary** in the provider settings to keep them editable in T3 Code until then. **Send now** makes Claude read the message immediately and may cancel active tool calls. If Claude drops an unread steer, it returns to the queue. When you steer, T3 immediately asks Claude to move eligible shell commands and subagents to the background. Claude can then read your message while the work continues. Other tools may need to finish first. If delivery is uncertain, T3 Code can show the text so you can decide whether to resend.
- **Usage limits**: Mid-turn limit hits display the window and reset time; Claude holds the turn until reset, or you can stop and resume later.
- **Task lists**: Add `CLAUDE_CODE_ENABLE_TODO_TOOLS=1` in the instance's **Environment → Variables** to show Claude's task list progress in web and desktop threads.
- **Auto mode**: Uses Claude Code's native auto mode (disabled if `disableAutoMode` is set in Claude's managed, user, or project settings). See [Permission modes](./permission-modes.md).

## Skills and MCP sign-in

- **Skills**: Loaded from `<CLAUDE_CONFIG_DIR>/skills`, the project's `.claude/skills` (config dir wins on name collisions), and enabled Claude plugins (e.g. `plugin:review`). Invoke via `$`. Send `disable-model-invocation` skills one per message.
- **MCP OAuth**: When a Claude MCP server needs sign-in, open **Settings → Tools**, select **Sign in** next to the server, approve in your browser, and paste the final redirect URL into T3 Code (**Finish sign-in**). Connectors added on `claude.ai` authenticate there instead.

## Claude in Chrome

When the [Claude in Chrome extension](https://code.claude.com/docs/en/chrome) is installed in a common Chrome, Edge, Brave, or other Chromium browser profile on the machine that runs Claude, new Claude sessions start with Claude in Chrome on. Ask Claude to use your browser when a task needs your signed-in sites. Claude still uses T3 Code's own browser for normal preview work.

- You need a direct Anthropic `/login` plan. The extension must be on and signed in to the same Claude account. Claude Code keeps Chrome off for API keys, `setup-token`, Bedrock/Vertex, WSL, and organizations that block it. The first connection can ask you to restart your browser.
- T3 Code looks for the extension only on the machine that runs Claude. Claude Code picks the browser it connects to.
- If T3 Code does not find your browser profile, add `--chrome` to **Launch arguments**.
- To turn it off, add `--no-chrome` to **Launch arguments**. You can also set `CLAUDE_CODE_ENABLE_CFC=0` in the instance's **Environment → Variables** or in your user or managed Claude settings. Or turn off **Enabled by default** in Claude Code's `/chrome` menu.
- Turning off **Settings → Browser → Agent browser access** only stops T3 Code from turning it on automatically. Your explicit Claude in Chrome settings still apply. Project settings cannot turn it on.
- Claude acts on sites under your normal Claude permissions. Your permission mode and rules decide when it asks first.

## OpenRouter and local routers

Create a separate Claude instance with its own config directory (e.g. `~/.claude_openrouter`, after running `/logout` if it had a cached Anthropic login) and set **Environment variables**:

| Variable               | Value                                    |
| ---------------------- | ---------------------------------------- |
| `ANTHROPIC_BASE_URL`   | `https://openrouter.ai/api`              |
| `ANTHROPIC_AUTH_TOKEN` | Your OpenRouter API key (mark Sensitive) |
| `ANTHROPIC_API_KEY`    | Explicitly empty                         |

Add unlisted OpenRouter models via **Add custom model** in the instance settings. See the [OpenRouter Claude Code guide](https://openrouter.ai/docs/cookbook/coding-agents/claude-code-integration) or [Claude Code Router](https://github.com/musistudio/claude-code-router) for local router setup.

**CLIProxyAPI**: To keep Claude's prompt cache working through a [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) hub:

1. Add `t3-code` to `upstream.claude.header-defaults.native-entrypoints` in the hub's config. Without it, the hub rewrites T3 Code's requests, and a thread can write most of its conversation to the cache again.
2. Then add `ENABLE_PROMPT_CACHING_1H=1` to the Claude instance's **Environment variables**. Without it, the cache lasts 5 minutes instead of 1 hour.
