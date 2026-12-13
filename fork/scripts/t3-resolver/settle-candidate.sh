#!/usr/bin/env bash
# Promote a published candidate once its checks pass and Codex's GitHub review of
# that exact SHA finds nothing. Failed checks or Codex findings return the request
# to the resolver to fix and publish again, a limited number of times. The
# resolver already reviewed its work locally (T3-RESOLVER.md, step 7), so the
# GitHub review is a second look: when Codex is out of Code Review usage, or
# posts no review in time, passing checks are enough.
# Exit 0 dispatched promotion, 3 left the candidate for review, 5 returned the
# request for a fix (details on stderr); others are errors.
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
[[ $# == 1 ]] || die "Usage: $0 <request_run_id>"
valid_run_id "$1" || die "Expected a numeric request run ID."
ledger="$resolver_home/requests/$1.json"
[[ -f $ledger ]] || die "Request has not been claimed."
jq -e '.status == "published" and (.candidate_sha | test("^[0-9a-f]{40}$"))' "$ledger" >/dev/null ||
  die "Request has not been published."
candidate_sha=$(jq -r .candidate_sha "$ledger")
main_sha=$(jq -r '.published_main_sha // .main_sha' "$ledger")
issue_number=$(jq -r .issue_number "$ledger")
published_at=$(jq -r .published_at "$ledger")
checks_run_id=$(jq -r '.checks_run_id // empty' "$ledger")
valid_run_id "$checks_run_id" || die "Published request is missing its validation run ID; republish the candidate."
checks_run_url="https://github.com/$fork_repo/actions/runs/$checks_run_id"
# Waiting does not touch the checkout or ledgers, so let other helpers run.
flock -u 9

leave_for_review() {
  # Literal Markdown backticks.
  # shellcheck disable=SC2016
  printf 'Candidate `%s` was not promoted automatically: %s. It needs human review.\n' "$candidate_sha" "$1" |
    fork_gh issue comment "$issue_number" --repo "$fork_repo" --body-file -
  echo "Left candidate for review: $1" >&2
  exit 3
}

# Reopens the claim so publish-candidate.sh accepts a fixed candidate.
send_back() {
  local attempts
  attempts=$(jq -r '.fix_attempts // 0' "$ledger")
  ((attempts < ${FORK_FIX_ATTEMPTS:-2})) || leave_for_review "$1 after $attempts fix attempts"
  flock 9
  jq --argjson now "$(date +%s)" '. + {status:"claimed", claimed_at:$now, fix_attempts:((.fix_attempts // 0) + 1)}' "$ledger" | write_ledger
  echo "$1 ($2). Fix the candidate and publish it again." >&2
  exit 5
}

[[ $(remote_main) == "$main_sha" ]] || leave_for_review "fork main changed since publication"
codex='chatgpt-codex-connector[bot]'
deadline=$((SECONDS + ${FORK_SETTLE_TIMEOUT:-3600}))
requested_review=false
review_deadline=
settled=false
while [[ $settled == false ]] && ((SECONDS < deadline)); do
  # An unchanged SHA can leave a previous run's result in the PR while its retry runs.
  pr=$(fork_gh pr list --repo "$fork_repo" --head sync/candidate --base upstream-main --state open \
    --json number,headRefOid,body,createdAt --jq '.[0] // empty')
  if [[ -n $pr ]] && jq -e --arg sha "$candidate_sha" --arg url "$checks_run_url" \
    '.headRefOid == $sha and (.body | contains("as candidate `" + $sha + "`")) and
      (.body | capture("Checks: \\*\\*[a-z_]+\\*\\* \\((?<url>[^)]+)\\)").url == $url)' <<<"$pr" >/dev/null; then
    checks=$(jq -r '.body | capture("Checks: \\*\\*(?<result>[a-z_]+)\\*\\*").result' <<<"$pr")
    number=$(jq -r .number <<<"$pr")
    if [[ $checks != success ]]; then
      send_back "Checks finished with $checks" "$(jq -r '.body | capture("Checks: \\*\\*[a-z_]+\\*\\* \\((?<url>[^)]+)\\)").url' <<<"$pr")"
    fi
    # Codex keeps its latest review state in a summary comment.
    review=$(fork_gh api --paginate "repos/$fork_repo/issues/$number/comments" --jq ".[] | select(.user.login == \"$codex\") | .body" |
      sed -n 's/.*<!-- codex-review-state:v1 \(.*\) -->.*/\1/p' | tail -n 1)
    if [[ -n $review ]] && jq -e --arg sha "$candidate_sha" '.code_review | .commit_sha == $sha and .status == "completed"' <<<"$review" >/dev/null; then
      jq -e '.code_review.has_any_findings == false' <<<"$review" >/dev/null || send_back "Codex review has findings" "review comments on PR #$number"
      settled=true
      continue
    fi
    # Code Review usage is separate from the plan's other Codex usage and runs out.
    out_of_usage=$(fork_gh api --paginate "repos/$fork_repo/issues/$number/comments" \
      --jq ".[] | select(.user.login == \"$codex\" and (.created_at | fromdateiso8601) >= $published_at and (.body | test(\"usage limits.*code reviews\"; \"i\"))) | .id" | wc -l)
    [[ -n $review_deadline ]] || review_deadline=$((SECONDS + ${FORK_REVIEW_WAIT:-1200}))
    if ((out_of_usage > 0)) || ((SECONDS >= review_deadline)); then
      echo "No Codex GitHub review of $candidate_sha (out of Code Review usage or none in time); promoting on checks and the local review." >&2
      settled=true
      continue
    fi
    # Codex reviews automatically only when a PR opens, not when a later
    # candidate updates it. It ignores the workflow bot, so ask as the owner.
    if [[ $requested_review == false ]] && (($(jq -r '.createdAt | fromdateiso8601' <<<"$pr") < published_at)); then
      fork_gh pr comment "$number" --repo "$fork_repo" --body "@codex review"
      requested_review=true
    fi
  fi
  sleep 60
done
[[ $settled == true ]] || leave_for_review "checks did not finish in time"

flock 9
[[ $(remote_main) == "$main_sha" ]] || leave_for_review "fork main changed since publication"
fork_gh workflow run fork-sync.yml --repo "$fork_repo" --ref main -f mode=promote -f "candidate_sha=$candidate_sha"
jq --argjson now "$(date +%s)" '. + {promote_dispatched_at:$now}' "$ledger" | write_ledger
echo "Checks passed with no Codex findings; dispatched promotion of $candidate_sha."
