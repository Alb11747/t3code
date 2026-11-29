# Claude

T3 Code drives your Claude Code installation, login, skills, and plugins. See [provider setup](./install.md#providers) for initial installation.

## Multiple accounts and presets

Isolate separate Claude accounts or router presets with distinct `CLAUDE_CONFIG_DIR` directories:

```bash
mkdir -p ~/.claude_personal
CLAUDE_CONFIG_DIR=~/.claude_personal claude auth login
```

Add a second Claude instance in **Settings → Providers** (or **Add Claude account** on mobile) pointing **CLAUDE_CONFIG_DIR path** to `~/.claude_personal` (leave empty for the default directory). Always use `CLAUDE_CONFIG_DIR` rather than `HOME` so system keychain paths stay intact.

- Existing threads can only switch between Claude instances sharing the same config directory.
- Put API keys and endpoint overrides in **Environment variables** (not **Launch arguments**).
- Paths in `--settings` and `--append-system-prompt-file` expand `~` to the server's home directory; other relative paths resolve from the thread's workspace.

## Compact long conversations

- **Auto-compact threshold**: Set **Auto-compact after** (`100000`–`1000000` tokens) in the Claude instance settings to trigger summarization earlier without changing the model's context window.
- **Manual compaction**: Send `/compact` in chat.

**Compact idle threads** in **Settings > Providers > Advanced** chooses when
to compact. Each Claude provider's settings can override the timing.

- **Never** skips idle compaction and Claude's resume prompt. **Auto-compact after**
  still applies, and you can still compact by hand.
- **When you return** shows a **Compact** chip next to Send for a long conversation once its prompt cache expires. Click it to switch to **Keep** if you want the full history.
- **Before the cache expires** compacts an idle thread shortly before its prompt
  cache expires, while the history is still cached. This is the default.

Before the cache expires, how large a thread must be depends on how likely you are
to come back to it. Each group has its own switch and minimum context size. Left
empty, the minimum is the size from which compacting saves weekly usage on the
plan of the account the thread's cache is on (Pro when T3 Code cannot tell); the
field shows it, such as "Auto: 168k (Max 308k)". Type a number to fix it, or clear
the field to go back to the computed one.

- **Compact waiting threads** (about 130,000 tokens on Pro) covers threads something will wake:
  a watched pull request or issue, awaited subagents or background work, or a
  scheduled task targeting the thread, including enabled webhooks. It also covers
  threads waiting on a machine link, a question you can answer in a new message, a
  guest message, or approval to implement a proposed plan. This holds even when
  the thread is settled.
- **Compact open threads** (about 168,000 tokens on Pro) covers other unsettled threads.
- **Compact settled threads** (about 667,000 tokens on Pro) covers settled threads. It is off
  by default; turn it on if you often reopen settled threads. Compacting one keeps
  it settled.

The computed minimums come from `idleCompactionCosts` in `settings.json`: weekly
usage percent per million tokens of 1-hour cache writes, cache reads and output for
each plan (`plans.pro`, `plans.max`), the summary size (`summaryTokens`), the size a
thread resumes with after compacting (`compactedContextTokens`), and how likely each
group's threads are used again (`returnRates`). Every field is optional, but a plan you
override needs all three of its rates (`cacheWrite`, `cacheRead`, `output`). The
defaults are a 2026-11-29 fit by CLIProxyQuotaRouter; refresh them with
`python scripts/usage_cost.py --fit --json` in that repository, taking each plan's
median of the accounts' `write_1h`, `cache_read` and `output` `pct_per_mtok`.
A thread compacts when the chance it is used again, times the cache write that
compacting saves, outweighs reading the context and writing the summary now.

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

Compacting a thread after its prompt cache expired normally writes the whole old
history back to the cache, even though the summary replaces it. Turn on **Skip
cache writes on cold compaction** in the Claude provider settings to compact
without prompt caching when the cache from the thread's last turn has expired,
by the lifetime Claude reported for it, and Claude is no longer running for it.
Your next message turns caching back on, which starts Claude once more. Other
compactions are unchanged. This saves usage only if every gateway or proxy
between Claude Code and Anthropic forwards requests without cache markers
unchanged; some add their own. These compactions send
`X-CPA-Prompt-Cache-Mode: explicit`, which a CLIProxyAPI build that honors the
header uses to skip its own markers. If another thread kept the same history
cached, that history costs ordinary input instead of a cheap cache read.

## Steering, usage limits, and tasks

- **Steering**: Messages go to Claude's native queue by default and show as unread until Claude finishes the active tools and reads them. Select **Steer delivery → At tool boundary** in the provider settings to keep them editable in T3 Code until then. **Send now** makes Claude read the message immediately and may cancel active tool calls. If Claude drops an unread steer, it returns to the queue. If delivery is uncertain, T3 Code can show the text so you can decide whether to resend.
- **Usage limits**: Mid-turn limit hits display the window and reset time; Claude holds the turn until reset, or you can stop and resume later.
- **Task lists**: Add `CLAUDE_CODE_ENABLE_TODO_TOOLS=1` in the instance's **Environment → Variables** to show Claude's task list progress in web and desktop threads.
- **Auto mode**: Uses Claude Code's native auto mode (disabled if `disableAutoMode` is set in Claude's managed, user, or project settings). See [Permission modes](./permission-modes.md).

## Skills and MCP sign-in

- **Skills**: Loaded from `<CLAUDE_CONFIG_DIR>/skills`, the project's `.claude/skills` (config dir wins on name collisions), and enabled Claude plugins (e.g. `plugin:review`). Invoke via `$`. Send `disable-model-invocation` skills one per message.
- **MCP OAuth**: When a Claude MCP server needs sign-in, click **Sign in** on the thread notice, approve in your browser, and paste the final redirect URL into T3 Code (**Finish sign-in**). Connectors added on `claude.ai` authenticate there instead.

## Claude in Chrome

To use the [Claude in Chrome extension](https://code.claude.com/docs/en/chrome) in T3 Code threads, add `--chrome` to **Launch arguments** in the Claude instance settings (applies to new sessions). Requires a direct Anthropic `/login` plan—not supported with API keys, `setup-token`, Bedrock/Vertex, or WSL.

## OpenRouter and local routers

Create a separate Claude instance with its own config directory (e.g. `~/.claude_openrouter`, after running `/logout` if it had a cached Anthropic login) and set **Environment variables**:

| Variable               | Value                                    |
| ---------------------- | ---------------------------------------- |
| `ANTHROPIC_BASE_URL`   | `https://openrouter.ai/api`              |
| `ANTHROPIC_AUTH_TOKEN` | Your OpenRouter API key (mark Sensitive) |
| `ANTHROPIC_API_KEY`    | Explicitly empty                         |

Add unlisted OpenRouter models via **Add custom model** in the instance settings. See the [OpenRouter Claude Code guide](https://openrouter.ai/docs/cookbook/coding-agents/claude-code-integration) or [Claude Code Router](https://github.com/musistudio/claude-code-router) for local router setup.
