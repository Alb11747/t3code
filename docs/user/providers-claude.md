# Claude

T3 Code uses Claude Code's login and configuration. Start with the default provider
for one account; [provider setup](./install.md#providers) covers installation and
shared provider settings.

## Separate accounts or configurations

Use a separate Claude config directory for each account. This also works for named
presets that need different Claude settings or a router connection.

Keep your existing account in the default directory. On the environment's machine,
create the second login:

```bash
mkdir -p ~/.claude_personal
CLAUDE_CONFIG_DIR=~/.claude_personal claude auth login
```

Add another Claude instance in **Settings > Providers**:

| Instance        | Binary path | CLAUDE_CONFIG_DIR path |
| --------------- | ----------- | ---------------------- |
| Claude Work     | `claude`    | Leave empty            |
| Claude Personal | `claude`    | `~/.claude_personal`   |

On mobile, tap **Add Claude account** in **Settings > Providers** and enter a name and the
config folder. The login itself still happens on the environment's machine.

An empty config-directory setting uses Claude Code's normal configuration. The
custom setting changes `CLAUDE_CONFIG_DIR`, leaving `HOME` and the system keychain
location intact. Use the same variable for the login command. Setting `HOME`
instead can put credentials where this provider will not find them.

Check the account reported in provider settings after signing in. Existing
threads can switch only between Claude instances with the same config directory.
Separate account directories stay isolated, including their local conversation
state. Claude does not have Codex's shared-home and shadow-home arrangement.

For presets that differ only in API keys or endpoints, use the instance's
**Environment variables**. Variable assignments do not belong in **Launch arguments**.

File paths in the `--settings` and `--append-system-prompt-file` launch arguments
can start with `~` for the home directory of the machine running T3 Code. Any
other relative path is read from the thread's project folder, or its worktree.

Claude Code's verbose mode can stay enabled when you use Claude for text generation, including
thread titles, branch names, commit messages, and pull request descriptions. On a remote connection,
T3 Code uses the Claude configuration on the connected server.

## Compact long conversations

Set **Auto-compact after** in the Claude provider settings to an integer between
`100000` and `1000000`. For example, `300000` asks Claude to summarize at about
300,000 tokens. This changes when compaction happens, not the model's context
window. Leave it empty for Claude Code's default.

You can also send `/compact` in an existing conversation. Claude Code also
compacts automatically. To see context usage, see
[commands and skills](./composer.md#commands-and-skills).

When you return to a large thread after Claude's prompt cache expires, a
**Compact** chip with the thread's token count shows
next to the send button. While it is on, Enter summarizes the history first, then
sends your message. Click the chip to switch it to **Keep** and keep the full
history for that message. The mobile app shows the same chip, labelled with the
token count: tap it to keep the full history for that message. The cache lasts about an hour on a Claude
subscription and 5 minutes with an API key, Bedrock, or Vertex. See [commands and skills](./composer.md#commands-and-skills) for using
composer commands.

**Compact idle threads** in **Settings > Providers > Advanced** chooses when
to compact. Each Claude provider's settings can override the timing.

- **Never** skips idle compaction and Claude's resume prompt. **Auto-compact after**
  still applies, and you can still compact by hand.
- **When you return** shows the **Compact** chip described above.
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

## Usage limits

If your Claude subscription runs out of usage mid-turn, the thread shows which
limit was reached and the remaining wait when Claude provides a reset time.
Claude Code holds the turn until that window reopens, so it can keep showing as
working. Wait for the reset, or stop the turn and continue later. The warning's
timestamp shows when the displayed wait started.

## Steering

A steer goes to Claude's native queue by default. It shows as unread until Claude
finishes the tool calls it is running and reads it in the same turn. To keep steers
editable in T3 until the tools finish, open the Claude provider's settings and set
**Steer delivery** to **At tool boundary**.

**Send now** on a waiting message makes Claude read it at once, even if that cancels
the tools it is running. If Claude drops the steer before reading it, the message
returns to the queue. If delivery cannot be confirmed, T3 Code can show a notice
with its text so you can decide whether to send it again.

## Skills

Claude skills come from the config directory's `skills` folder and the project's
`.claude/skills` folder. If both define the same name, the config-directory copy
wins. Skills disabled in Claude's settings do not appear in the composer.

Use `$` in the composer to select a skill. Enabled installed Claude plugins,
and plugins synced from your claude.ai account, also contribute skills under
names such as `plugin:review`. Skills marked `disable-model-invocation` can
still be started by you. Invoke those one per message: Claude directly runs only
the last named skill and may try to start earlier ones through its Skill tool,
which refuses skills reserved for manual invocation.

## Task lists

To show Claude task lists in the web and desktop apps, add
`CLAUDE_CODE_ENABLE_TODO_TOOLS=1` under **Variables** in the Claude instance's
**Environment** section in **Settings > Providers**. Each update shows as a Tasks
row in the thread; open it to see every step.

## Sign in to an MCP server

When an MCP server you added to Claude needs you to sign in, the thread shows a notice with
**Sign in**, once per session; on mobile, tap the notice. Approve access on the page it opens. Your
browser then goes to a page that may not load, especially when Claude runs on another machine:
copy that page's address, paste it into T3 Code, and choose **Finish sign-in**. Claude keeps the
sign-in and reconnects the server. Connectors you added on claude.ai are signed in on claude.ai,
so T3 Code doesn't ask about them. Signing in needs permission to manage providers.

## Claude in Chrome

Claude threads can use the Claude in Chrome extension, which works in your own
Chrome with its sign-ins. T3 Code sessions load it only when asked: add `--chrome`
to **Launch arguments** in the Claude instance's settings in **Settings > Providers**.
It applies to sessions that start after you save. Set up the extension as you would
for Claude Code first; see Claude Code's [Chrome guide](https://code.claude.com/docs/en/chrome).

The instance must be signed in with `/login` on a direct Anthropic plan. Instances
that use an API key or a `claude setup-token` token don't get it, even with
`--chrome`, and neither do third-party providers such as Amazon Bedrock. Claude Code
doesn't support it in WSL.

## OpenRouter

Create a Claude instance with its own config directory, such as
`~/.claude_openrouter`, and keep **Binary path** set to `claude`. In that instance's
**Environment variables**, use:

| Variable               | Value                                     |
| ---------------------- | ----------------------------------------- |
| `ANTHROPIC_BASE_URL`   | `https://openrouter.ai/api`               |
| `ANTHROPIC_AUTH_TOKEN` | Your OpenRouter API key, marked Sensitive |
| `ANTHROPIC_API_KEY`    | An explicitly empty value                 |

If that Claude config directory has a cached Anthropic login, run `/logout` in a
Claude Code session using that directory before starting the router setup. Cached
login credentials can conflict with the router token.

Select the model you want in T3 Code. For an OpenRouter model outside the built-in
list, open that Claude instance in **Settings > Providers** and add its full model
ID with **Add custom model**. Then select it in the chat model picker.
`ANTHROPIC_DEFAULT_*_MODEL` variables map Claude Code aliases such as `sonnet`; they
do not replace the explicit model ID selected in T3 Code. Custom models may have
fewer effort, thinking, or context controls than built-in models.

Verify the model used in OpenRouter's activity dashboard. For current compatibility
requirements, use the
[OpenRouter Claude Code guide](https://openrouter.ai/docs/cookbook/coding-agents/claude-code-integration).

## Other routers

A local router uses an ordinary Claude provider instance. Give it a separate
config directory and put the router's endpoint and credential variables in that
instance's **Environment variables**. The router must run where the environment
can reach it. Follow the [Claude Code Router instructions](https://github.com/musistudio/claude-code-router)
for its installation and routing configuration.
