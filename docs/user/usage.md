# Usage and limits

Track token usage, cache hit rates, estimated API-equivalent costs, and pooled subscription quotas across all connected environments.

- **Open Usage**: Click **Usage** in the sidebar, press `mod+u` (web/desktop outside terminals), or pick **Usage** on mobile.
- **Quick shortcuts** (web/desktop on Usage): `C` (Cost), `T` (Tokens), `L` (Limits), `mod+Shift+1/2/3/4` (24h / 7d / 30d / 90d), `Esc` (back).

## Understand your usage

Usage aggregates history across Codex, Claude Code, Grok Build, OpenCode, Antigravity, GitHub Copilot, Pi, and Muse Code from your selected environments. Estimates reflect API-equivalent rates (not your subscription bill); **Premium** shows Fast/Ultrafast surcharge, and **Other** shows unsplit provider-reported costs.

- **Cache savings** compare the price of cached input with the full input price. A provider can report the total charge even when those rates are missing. Usage then shows **Unavailable** for savings. A partial amount covers only the cached input with known rates.
- **Show in Usage**: T3 Code reads an agent's local history only for agents you have turned on and allowed. The first time you open Usage, it asks which agents to include; change your answer per agent with **Show in Usage** in **Settings → Providers**. Grok Build, OpenCode Go, and Antigravity limits, Claude reset credits, and matching Claude limits to your account read the agent's sign-in, so they also wait for this permission.
- **Retention**: Servers keep scanned usage history for **92 days** by default (preserving Claude history after Claude's 30-day cleanup). Change `usageHistoryRetentionDays` in `<t3-home>/userdata/settings.json` (e.g. `365` or `"unlimited"`; views show up to 90 days).
- **Legacy Grok Build ACP**: Usage history stays visible for instances previously granted usage access.
- **Custom data directories**: Honors `CODEX_HOME`, `CLAUDE_CONFIG_DIR`, `GROK_HOME`, `COPILOT_HOME`, `PI_CODING_AGENT_DIR` / `PI_CODING_AGENT_SESSION_DIR`, `OPENCODE_DATA_DIR`, `ANTIGRAVITY_DATA_DIR`, and `XDG_DATA_HOME` (Muse). Use absolute or `~/` paths. Set `T3CODE_HOST_ID` to pin a container's host identity.
- **Exclusions**: Codex and Claude Code 2.0.63+ text-generation runs (titles, commits, PR text, review guides) are not included.

## See your year in Wrapped

**T3 Code Wrapped 2026** is a short story about your year: your models, your hours, and what your agents did across all your computers. It ends with a card you can share.

- **Open it**: Click the gift in the sidebar, run **Open Wrapped 2026** from the command palette, or type `/wrapped` in the composer. On mobile, it is at the top of **Usage**.
- **All your computers**: Every connected environment counts. One that is offline still counts if this device read it before. An environment on an older T3 Code is read from its threads, so some numbers are missing.
- **Other tools**: Wrapped can compare T3 Code with what your agents cost everywhere. That uses the same permission as Usage, so it asks first. Changing it later in **Settings → Providers** changes both.
- **Prices** are API-equivalent estimates, not what you paid, and start when T3 Code began storing token counts.
- **Privacy**: Rankings are looked up on your device, so Wrapped itself sends no numbers anywhere. The card has no project names, computer names, or prices.

## Read usage from the CLI

Run these commands on the machine hosting your T3 Code server. Each prints one JSON object for the running local environment. Use `--base-dir /path/to/t3-home` or `T3CODE_HOME` to select another local server.

```sh
t3 usage limits
t3 usage tokens
t3 usage cost --since 2026-09-01 --until 2026-09-26
```

`limits` reads cached quotas, counts duplicate accounts once, and reports remaining percentages, reset times, and when each account was checked. HTTP quotas appear under `quotaSources`. Check `notices` for failed readings. The command never refreshes providers or spends reset credits.

`tokens` and `cost` report daily totals by model. Each date defaults to today in UTC. Both dates are inclusive. Token totals count reasoning tokens once. Costs estimate what the same usage would cost at API rates. In `cost`, check `cacheSavingsStatus` before using `cacheSavingsUsd`. Check `unpricedRecords` for records with no known price and `accessRequests` for providers awaiting usage access in the app.

## Custom model prices and filtering

- **Custom prices & model mapping**: Open the environment dropdown on **Usage → Model prices** (or click **Set price** on an unpriced model) to set USD per million input/output/cache tokens, or set **Map to** to merge a preview/alias model ID into a target model's totals.
- **Filter models**: Add `usageModelFilter` to `<t3-home>/userdata/settings.json` (applied before **Map to**):

```json
{
  "usageModelFilter": {
    "include": [{ "provider": "claude", "model": "orbit-1" }, { "model": "orbit-2" }],
    "exclude": [{ "model": "drift-9" }]
  }
}
```

## Subscription limits

**Usage → Limits** pools subscription quotas per provider across connected environments and hubs (deduplicating the same account signed in on multiple machines).

- **In chat**: Run `/usage-limits` in the composer to view the current model's snapshot without running the agent, or enable **Settings → Appearance → Thread details → Usage limits** (web/desktop). Drag the grip at an item's left edge to move it on the thread details card.
- **Slices**: Codex and Claude slices are sized by plan, so a larger plan takes more of the bar. Click one for the account's details, such as its credits. If you recorded an end date for a subscription, quota that would reset after that date is not counted as a refill.
- **Reset credits**: Click an account segment/row to inspect plan details and redeem banked Codex/Claude reset credits via **Use reset** (Claude resets unavailable on macOS Keychain logins).
- **Provider notes**:
  - **OpenCode**: OpenCode 2 servers with usage reporting show Go allowances and Console budgets for the connected workspace. Local servers can also report Go usage from a Go API key (`OPENCODE_API_KEY`).
  - **Grok Build**: Reports monthly Auto + API quotas via `CURSOR_AUTH_TOKEN` or default-endpoint sign-in/`CURSOR_API_KEY`.
  - **Antigravity**: Google sign-ins report the Gemini and Claude/GPT 5-hour and weekly limits through `agy usage`, which needs Antigravity 1.5.22 or newer. The same Google account is not matched across environments, so it can appear once per environment. Managed accounts for which Google returns no quota numbers show a single note with a link instead.
  - **Muse Code**: Reports session/weekly limits after running in a thread (not persisted across restarts).
  - Pure API-key accounts generally do not report subscription limits.
- **Mobile widget**: Add the **Subscription usage** widget on iOS or Android to monitor Codex and Claude quotas from your home screen.

## Connect a CLIProxyAPI hub

Open **Settings → Providers → Usage sources → Add source → CLIProxyAPI hub** (**Add usage source** on mobile), choose the environment, and enter the hub URL and management key. Pools Codex, Claude, and Grok accounts under **Usage → Limits** (including Codex **Use reset**). Configure the provider's endpoint to the same URL if you want threads to display that hub's limits.

If Claude threads run through the hub, also [set it up to keep Claude's prompt cache](./providers-claude.md#openrouter-and-local-routers).

An account whose recorded subscription end has passed is hidden once the provider refuses to report its usage. It comes back by itself after you resubscribe or sign in again and its usage can be read.

### Keep Codex on subscription quota

**Settings → Threads → Usage limits** can keep Codex threads on subscription quota. This works only when Codex sends its requests through a hub running the quota router. A Codex login used directly stops at its own limit and can use purchased credits.

### Choose a thread's account

When a Claude or Codex provider sends its requests through a hub running the quota router and
the hub has two or more accounts for it, the composer shows an account chip next to the model
picker (on mobile, in the thread's settings sheet). **Automatic** lets the router pick; choosing
an account keeps the thread on it. On Claude, **Wait when it runs out** waits for that account to
reset instead of falling back to another one. With a quota router that supports one-time moves,
choosing a Claude account without waiting sends the thread there for its next request only. The
picker then returns to **Automatic**. A new thread can pick its account before its first
message. The choice belongs to the provider it was made for: after switching the thread to
another provider, it routes automatically until you pick again.

The chip also names the account the next message will use, for example **Auto · work**, and a
thread whose chosen account has run out shows where it falls back to (**work → spare**). The
router can move a thread when it compacts or while its context is small, so when a compaction
would continue on another account, the chip's menu and tooltip and the **Compact** controls say
so. If the account changes between what the chip showed and your send, T3 Code keeps your message,
names both accounts, and sends when you press again within half a minute; a change you made yourself does not stop the
send, and neither does a hub that does not answer within a second and a half. On mobile, a send
that would move the conversation to another account asks the same way, and the thread's settings
sheet shows where its next request and a compaction would go. Showing where a compaction goes
needs a quota router newer than 0.24.0.

While a Claude thread with **Wait when it runs out** is waiting for its account, it shows
**Stalling** and a banner (on mobile, a card) naming the account and when it has quota again.
**Switch account…** opens the picker; picking another account or **Automatic** sends the waiting
request there at once. When another account has quota, **Allow fallback until reset** keeps the
account but turns the wait off for now, so the request goes elsewhere. The wait comes back on its
own when the account resets (after an hour when the reset is unknown); until then the picker shows
when it ends. The banner offers no **Run now** here, because it would send the request to the
account that is out. **Snooze until reset** and **Pause until reset** wait out the reset instead,
and a paused turn continues at the reset. If none of these apply, **Stop turn** ends the turn.
This also appears when another tool set the wait, and the actions then change the thread's
choice in T3 Code. With a quota router older than 0.27.0, switching or allowing fallback
restarts the thread's current step.

When a thread's account runs out of usage before the reply starts and another account can serve it, the quota router (0.62.0 or newer) moves the request there instead of failing it. Shortly after that turn ends, the thread shows a notice such as "Switched from work (Pro) to spare (Max 5x): work (Pro) ran out of usage.", naming accounts as the account chip does, and agents see the same notice when they read the thread. A thread you keep on a chosen account is never moved this way.

A hub can also cap how much of an account's 5-hour limit shorter threads use, keeping the rest for long-running ones. A thread held by that short-session cap, chosen account or not, shows the same banner naming the cap. **Switch account…** moves it; there is no **Allow fallback until reset**, because the cap holds any shorter thread on that account.

Switching an existing thread re-sends its context to the new account as a cold cache write. The
menu says which account has the context cached, or that none has, in which case a switch costs
nothing extra. On web and desktop, picking another account while a large context (60,000 tokens or
more) is cached asks first. On Claude you can also compact first there, so the new account writes
only the summary.
The new account may not be able to use the conversation's earlier thinking. Messages, tool results
and files stay.

To see every choice in one place, open **Usage** → **Limits**. Each such hub gets a **Routing**
section listing every pinned thread with its account (**Remove** sets the thread back to
Automatic). Pins set outside T3 Code, for example by another tool, are listed by a shortened
session id and cannot be removed here. A choice marked **stored, not active** is saved in T3 Code
but has lapsed on the hub; T3 Code applies it again at the thread's next turn. Pins show when
they expire.

**Waiting for quota** lists the threads each account is holding back, why, and when that account
resets. **Run now** beside an account runs all of its threads that can run, each until its own
reset. It leaves out threads whose account is at 100%, because Run now could only move those to
another account. **Run now is on** lists every
thread you let past the router's limits, also while it is idle, and **Turn off** ends it. The
section also shows any safety-margin overrides and when each ends. **Clear…** on one gives that
thread the normal safety margin back.

Agents can manage the same routing: ask one which account has quota left, to move a thread to
another account, to let a Claude thread use the router's spare safety margin for a while,
to record the date an account's subscription ends, or to snooze a thread until its account has
quota again. An agent that starts a thread or a child task can also give it an account, and have
it wait for that account when it runs out. The wait applies to that thread. A fresh child
task uses Automatic routing by default. A history fork keeps an account when its history carries
account-bound thinking or the parent has an explicit pin. Other forks route automatically. To move
the fork afterwards, use `t3_thread_configure` with `account`. Waiting is available for Claude
threads. Name accounts by email address, or by the part before the `@` when no other account
shares it.

Agents can also redeem a banked reset credit for you, but only after you turn on **Settings** →
**Threads** → **Usage limits** → **Let agents redeem reset credits**. It is off by default. An agent
should redeem only when you ask it to or its instructions allow it, and a redeemed reset cannot be
taken back.

### Models the hub answers with another model

A hub can route a retired model ID to a newer model (CLIProxyAPI's `oauth-model-alias`), so a
request for Claude Opus 4.7 is answered by Claude Opus 5.5. When a Claude or Codex provider's
custom endpoint is a hub T3 Code holds the management key for (the endpoint's scheme, host and
port must match the hub URL you entered), model pickers (composer, Settings, scheduled tasks, mobile) and the model
list agents read leave such IDs out. A thread, task or default already on one keeps it, and its
picker says **Answered by …** so you can switch to the real model. **Use the newest … model**
never picks a retired ID. When a reply came from another model than its turn asked for, the
reply's details say so, for example **Claude Opus 5.5, asked for Claude Opus 4.7**; for Codex,
which does not report the model that answered, T3 Code takes it from the hub's alias list when
the turn completes. T3 Code reads the alias list with the hub's usage, so a change on the hub shows
after the next usage refresh, or within a minute of opening a model picker.

## Connect an HTTP quota source

Open **Settings → Providers → Usage sources → Add source → HTTP quota source** (**Add usage source** on mobile) with a GET endpoint (and optional bearer token) returning:

```json
{
  "version": 1,
  "accounts": [
    {
      "id": "primary",
      "label": "My coding plan",
      "providerInstanceId": "work-codex",
      "windows": [
        {
          "id": "monthly",
          "kind": "monthly",
          "label": "Monthly budget",
          "usedPercent": 35,
          "resetsAt": "2026-12-01T00:00:00Z"
        }
      ]
    }
  ]
}
```

`kind` is `session`, `weekly`, `monthly`, or `other`. Setting `providerInstanceId` binds the quota windows to that instance's thread details card.
