# Fork procedures

Follow the [root fork rules](../AGENTS.md#fork-rules). [External contributors](README.md#external-contributors) use focused checks and their own fork for PRs, issue comments for investigations and scoped patches for partial syncs. Maintainers own upstream filing, integration, syncs and releases. Read the relevant [guide](README.md) sections before work.

## Upstream issues and pull requests

- **Read the [issue and upstream rules](upstream-work.md) before you** file, edit or comment on an issue in either repo, prepare, open or maintain an upstream PR, or take over a contributor's PR.
- Report verified upstream bugs even when they do not block the task. Keep fork-only bugs out of `pingdotgg/t3code`. Features, product changes and discussions stay fork-only unless asked.
- For issues and PRs, recheck state and labels immediately before any push or comment. Never comment on closed issues or PRs. Hold pushes and comments on an upstream PR labeled `takeover:in-progress`, regardless of elapsed time. Never rebase or force-push a taken-over upstream branch. Maintaining a PR does not authorize merging it.
- Remove private paths, accounts, thread IDs, projects, assignments, budgets and secrets from public issues, PRs and comments.

## Bugs and blockers

Check [approval requirements](../AGENTS.md#hosts-and-safety) before resolving a blocker.

- Treat failed checks, stuck syncs and encountered bugs as part of the task. Attribute failures upstream only with reproduction on fetched upstream or matching upstream CI evidence. The fork owns unexplained and fork-only failures ([blocker workflow](README.md#when-something-blocks-your-work)).
- Check fetched upstream, open issues/PRs and [CHANGES.md](CHANGES.md) before writing a fix. Sync already-shipped upstream fixes and prefer carrying a sound existing PR over competing.
- Carry urgent blockers immediately. Otherwise wait for upstream PR review to settle. When no fix is ready, quarantine only the specific failing upstream test with its issue URL and reason. Never weaken a check to get a fork change through.
- Within the [job budget](#syncs-and-releases), rerun intermittent hosted failures once except for pinned syncs. Fix or report the flake even if it passes, and repair repeated failures before continuing. Schedule continuation when a job budget blocks work. Use diagnostics or Labs for missing evidence instead of pushing retries. Continue independent work while awaiting any user approval.

## Implementation and landing

- After the last edit, run focused tests, format, lint, `git diff --check` and a typecheck of touched packages before review or landing. Check both exit status and `error TS` lines. Vitest skips typechecking. Run `effect-tsgo tsrs --noEmit` in each touched package, or `vpr check` at the root for format, lint and types in one pass. Lint with `vp exec effect-tsgo vp lint`; plain `vp lint` rejects the `effecttsgo` plugin since upstream #53461 moved typechecking into the lint pass.
- Choose the cheapest checks that cover fork differences. Ask before weakening or deleting any fork regression test. When a requested fix deliberately changes the behavior a test pins, replace those cases with tests of the new behavior without asking. Remove obsolete CI steps only when coverage is preserved. Reuse upstream CI at its tested SHA and explain baseline failures. For tooling changes run only relevant checks. Authorized work includes landing unless explicitly local-only. Ask if scope or destination is unclear. Rebase unpublished work on fetched `origin/main` and rerun checks whose inputs changed. An identical tree can reuse validation with a [fresh receipt](README.md#adding-a-change).
- Include issue and PR links. Update the original [CHANGES.md](CHANGES.md) entry for follow-ups. Use `Upstream-PR:` for auto-retiring commits and separate entries with `Related PR:` for fork-only follow-ups ([trailer rules](README.md#adding-a-change)).
- **Read the [checks by area](README.md#checks-by-area) before you** run or change the dev runner, or change fork settings, installs, relaunches, accounts, router pins, cache waits, wait reports, migrations, message delivery, restarts, wakes, completions, steers, queued turns or compactions. Change [Codex credit checks and usage limits](rules.md#codex-credit-limits) together across T3 Code, CodexResets and CLIProxyQuotaRouter.
- Use the [cache checklist](README.md#prompt-cache-hit-rate) to verify [prompt-cache reuse](rules.md#prompt-cache-reuse). Measure before and after when real traffic could lose hits. Keep scope intact when misses are hypothetical. For every T3-caused miss, reproduce the incident in a test that fails before the fix and passes afterward. Identify the incident date and thread in a comment.

## Syncs and releases

- Only the Main coordinator, the T3 lead or an owner they assign runs syncs, promotions and releases, or changes signing, release feeds or webhooks. They read the [sync and release rules](sync-and-release.md) first. Everyone else hands that work to the T3 lead, with one exception: if a stuck sync blocks your work, read those rules and follow [A stuck sync](README.md#a-stuck-sync).
- Check for open sync requests before pushing to `main`. While a sync is pinned, never start a fresh sync, rerun the original workflow or push anything the sync guard does not accept, except a workflow fix that sync needs ([waiting](README.md#waiting-for-a-sync)). Never merge a sync review PR.
- Before landing an app change, add it to the active release batch. Pushing does not release ([release lineage](README.md#release-lineage)).
- Preserve [features.md](features.md) and [rules.md](rules.md) through syncs and releases. Describe behavior and defaults in features and non-obvious guarantees under stable rule IDs in rules. Keep ticket references and work status out of both files. Put procedures in [README.md](README.md).
- Ordinary hosted Actions jobs need no approval within 150 jobs per rolling 24 hours. Ask before exceeding or raising the limit. Actual payments require separate authorization.
- Every T3 Code thread loads this file. Put rules that only sync or release owners need in [sync-and-release.md](sync-and-release.md), not here.
