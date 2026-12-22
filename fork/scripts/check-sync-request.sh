#!/usr/bin/env bash
# Check the proposed main update. Exit 3 means wait, other failures are errors.
set -euo pipefail
repo=Alb11747/t3code
base=${1:-$(git rev-parse refs/remotes/origin/main)}
tip=${2:-$(git rev-parse HEAD)}
busy=$(gh run list -R "$repo" -w fork-sync.yml -L 20 --json status --jq '.[] | select(.status != "completed") | .status')
review=$(gh pr list -R "$repo" --head sync/candidate --base upstream-main --state open --json url --jq '.[0].url // empty')
if [[ -n $busy || -n $review ]]; then
  echo "Wait for the running sync or candidate review $review before moving main." >&2
  exit 3
fi
# The publisher refuses its finished build when main gained code meanwhile.
release=$(gh run list -R "$repo" -w fork-release.yml -L 20 --json status,url --jq 'map(select(.status != "completed"))[0].url // empty')
if [[ -n $release ]]; then
  echo "Wait for the running release $release before moving main." >&2
  exit 3
fi
request=$(gh issue list -R "$repo" --label fork-sync --state open --json url --jq '.[0].url // empty')
if [[ -n $request ]]; then
  # shellcheck source=t3-resolver/docs-only.sh
  source "$(dirname "${BASH_SOURCE[0]}")/t3-resolver/docs-only.sh"
  if [[ $base != "$tip" ]] && sync_docs_only "$base" "$tip"; then
    # A candidate can be published before its check run or review PR appears.
    relation=$(gh api "repos/$repo/compare/sync%2Fcandidate...$base" --jq .status)
    if [[ $relation != ahead && $relation != identical ]]; then
      echo "Wait for the published sync candidate before moving main." >&2
      exit 3
    fi
    echo "Documentation only. The resolver must include this update before publication."
    exit 0
  fi
  echo "Sync request $request is open. Wait for it or resolve it before pushing." >&2
  exit 3
fi
echo "No sync request is open."
