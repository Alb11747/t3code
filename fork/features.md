# T3 Code fork features

Each link opens the [product rules](rules.md) for that capability.

## Send and receive messages

- [Send a passive or timed FYI](rules.md#fyi-wake) and [see unread FYIs in a child’s report](rules.md#fyi-completion).
- [Steer active work](rules.md#steer-delivery), [queue a separate turn](rules.md#queue-order) or [start a queued message and check its receipt](rules.md#start-receipts).
- [Address threads by link, short ID or alias](rules.md#thread-addressing) and [follow results across provider switches](rules.md#completion-binding).

## Coordinate work

- [Assign a reporting owner](rules.md#reporting-owner), [group reporting threads and inspect their inboxes](rules.md#lineage), and [answer questions and approvals](rules.md#owner-attention).
- [Delegate from a thread, script or CLI across projects and environments](rules.md#delegation-scope) and [choose when child results wake the parent](rules.md#delegation-wakes).
- [Inspect active and waiting work](rules.md#work-status), [manage question timeouts](rules.md#question-waits) and [watch GitHub issues](rules.md#issue-watches).
- [Set auto-settle per thread](rules.md#settlement) or [snooze until an account reset](rules.md#reset-snooze).

## Automate tasks

- [Schedule by time zone, run without a project or move a webhook](rules.md#schedule-target).
- [Choose a scheduled model or follow a family](rules.md#schedule-selection) and [gate runs with stateful checks](rules.md#scheduled-outcome).

## Manage conversations

- [Select a model by family](rules.md#model-selection), [inspect the actual model and handoff](rules.md#context-handoff) and [enable free Codex prompt suggestions](rules.md#prompt-suggestions).
- [Compact and send](rules.md#compact-and-send), [set compaction defaults](rules.md#compaction-policy), [track context usage](rules.md#compaction-notice) and [fork at a compaction boundary](rules.md#conversation-forks).
- [Reuse warm sessions](rules.md#prompt-cache-reuse), [recover interrupted work](rules.md#restart-delivery) and [retry provider failures](rules.md#provider-recovery).

## Manage accounts and usage

- [Choose an account](rules.md#account-choice), [inspect pooled limits and switch history](rules.md#usage-visibility) and [control funding](rules.md#routing-and-funding).
- [Check Codex exhaustion](rules.md#codex-credit-limits), [manage resets and grants](rules.md#quota-recovery), [distinguish holds from warm stalls](rules.md#cache-waits) and [receive delayed wait notices](rules.md#wait-reports).

## Work with projects and installations

- [Search messages and maintain thread notes](rules.md#thread-history), [find work using a folder](rules.md#workspace-ownership) and [use shortcuts and remote file downloads](rules.md#client-continuity).
- [Manage settings through agents](rules.md#agent-settings), [inspect diagnostics](rules.md#diagnostics) and [archive tool output or isolate development data](rules.md#data-isolation).
- [Keep Windows agents running in the tray](rules.md#windows-tray), [update fork installations](rules.md#release-continuity) and [retain elevation across updates](rules.md#update-privileges).
