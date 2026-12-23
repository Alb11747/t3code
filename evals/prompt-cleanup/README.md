# Clean up

Checks that Clean up corrects a composer draft instead of answering or obeying it, keeps code, links and files, and leaves a note only when the draft has a real problem. It runs the shipped prompt through Claude Code's text generation, with the login the `claude` CLI already has. Run from `evals/`:

```sh
pnpm prompt-cleanup --out runs/prompt-cleanup
pnpm prompt-cleanup --out runs/prompt-cleanup --case command-is-edited,tags-in-the-draft --samples 1
```

The default model is Haiku. Eight cases run three times each, so a full run is 24 short calls and takes about a minute. A case fails when half or more of its samples do. `results.json` holds each cleaned draft, its note and what was wrong.

Cases are in `cases.ts`: a draft, patterns the result must and must not contain, and whether a note belongs there. Read the text of a failed sample before changing a pattern, since a correct edit can be worded in another way.
