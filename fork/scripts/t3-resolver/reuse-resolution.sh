#!/usr/bin/env bash
# Copy whole-file resolutions from an earlier local resolve/<run> merge into
# this request's stopped upstream merge. A file is copied only when its three
# index stages equal that file's stages in the earlier merge and its worktree
# still holds the untouched conflict. Nothing is staged: review each copied
# file, then `git add` it yourself.
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
[[ $# == 2 && $2 =~ ^resolve/[1-9][0-9]*$ ]] || die "Usage: $0 <request_run_id> resolve/<earlier run id>"
load_claim "$1"
source_branch=$2
[[ $source_branch != "resolve/$1" ]] || die "Reuse needs an earlier request's branch, not this one."
cd "$resolver_home/repo"
export GIT_LITERAL_PATHSPECS=1
[[ $(git branch --show-current) == "resolve/$1" ]] || die "The checkout is not on resolve/$1."
[[ $(git rev-parse -q --verify MERGE_HEAD || true) == "$upstream_sha" ]] ||
  die "Reuse applies only while the request's upstream merge is stopped."
source_sha=$(git rev-parse -q --verify "refs/heads/$source_branch^{commit}") || die "No local $source_branch branch."
# Review fixes and late documentation merges may follow the resolution.
# Never search the fork's own history for a convenient match.
merge=$source_sha
while ! git merge-base --is-ancestor "$merge" "$main_sha"; do
  read -r -a parents <<<"$(git rev-list --parents -n 1 "$merge")"
  if ((${#parents[@]} == 3)); then
    if git merge-base --is-ancestor "${parents[2]}" "$upstream_sha"; then break; fi
    git merge-base --is-ancestor "${parents[2]}" "$main_sha" ||
      die "$source_branch merged an upstream commit outside this request's pin."
  elif ((${#parents[@]} != 2)); then
    die "Unexpected history on $source_branch."
  fi
  merge=${parents[1]}
done
git merge-base --is-ancestor "$merge" "$main_sha" && die "$source_branch must end at its upstream merge commit or its review fixes."

# Prints the commit below a first-parent run of retirement reverts, then the
# reverted SHAs, so both merges can be held to the same retirement set.
retirements() {
  local commit body reverted=()
  commit=$(git rev-parse "$1^{commit}")
  while (($(git rev-list --parents -n 1 "$commit" | wc -w) == 2)); do
    if git merge-base --is-ancestor "$commit" "$main_sha"; then break; fi
    body=$(git log -1 --format=%B "$commit")
    grep -qE '^This reverts commit [0-9a-f]{40}' <<<"$body" || break
    mapfile -t -O "${#reverted[@]}" reverted < <(grep -oE '^This reverts commit [0-9a-f]{40}' <<<"$body" | cut -d' ' -f4)
    commit=$(git rev-parse "$commit^")
  done
  echo "$commit"
  ((${#reverted[@]} == 0)) || printf '%s\n' "${reverted[@]}" | sort -u
}
live=$(retirements HEAD)
earlier=$(retirements "${parents[1]}")
[[ $(head -n 1 <<<"$live") == "$main_sha" ]] || die "Only retirement reverts may sit between the request's main and the stopped merge."
git merge-base --is-ancestor "$(head -n 1 <<<"$earlier")" "$main_sha" ||
  die "$source_branch started from a fork main this request's main does not contain."
[[ $(sed 1d <<<"$live") == "$(sed 1d <<<"$earlier")" ]] ||
  die "$source_branch retired different fork patches; resolve this request by hand."

# Recompute both merges without a worktree or index. New objects go to a
# disposable store so the resolver clone and its rr-cache are never written.
scratch=$(mktemp -d "$resolver_home/reuse.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
objects=$(cd "$(git rev-parse --git-common-dir)/objects" && pwd)
isolated() { GIT_OBJECT_DIRECTORY=$scratch/objects GIT_ALTERNATE_OBJECT_DIRECTORIES=$objects git "$@"; }
mkdir "$scratch/objects"
# Writes "<path>\t<stage>:<mode>:<oid>,..." per conflicted path from
# `<mode> <oid> <stage>\t<path>` records, the format of ls-files -u and merge-tree.
stage_map() {
  local record path
  while IFS= read -r -d '' record; do
    [[ $record == *$'\t'* ]] || continue
    path=${record#*$'\t'}
    [[ $path != *[$'\t\n']* ]] || continue
    read -r mode oid stage <<<"${record%%$'\t'*}"
    printf '%s\t%s:%s:%s\n' "$path" "$stage" "$mode" "$oid"
  done | sort | awk -F'\t' '{ if ($1 in s) s[$1] = s[$1] "," $2; else s[$1] = $2 } END { for (p in s) print p "\t" s[p] }' | sort
}
merge_tree() {
  local code=0
  isolated merge-tree --write-tree -z --no-messages "$1" "$2" >"$3" || code=$?
  ((code <= 1)) || die "Could not recompute the merge of $1 and $2."
}
merge_tree HEAD "$upstream_sha" "$scratch/live"
merge_tree "${parents[1]}" "${parents[2]}" "$scratch/earlier"
live_tree=$(head -c 40 "$scratch/live")
git ls-files -u -z | stage_map >"$scratch/index.map"
stage_map <"$scratch/live" >"$scratch/live.map"
stage_map <"$scratch/earlier" >"$scratch/earlier.map"

regular='^1:(100644|100755):[0-9a-f]+,2:(100644|100755):[0-9a-f]+,3:(100644|100755):[0-9a-f]+$'
reused_log="$resolver_home/logs/$1-reused.tsv"
copied=0
while IFS=$'\t' read -r path stages; do
  skip=
  case $path in
    fork/CHANGES.md | fork/T3-RESOLVER.md | fork/scripts/t3-resolver/* | .github/*) skip="excluded path" ;;
  esac
  if [[ -z $skip ]] && ! [[ $stages =~ $regular ]]; then skip="not a regular three-way conflict"; fi
  if [[ -z $skip ]] && ! grep -qxF -- "$path"$'\t'"$stages" "$scratch/live.map"; then skip="index differs from the stopped merge"; fi
  if [[ -z $skip ]] && ! grep -qxF -- "$path"$'\t'"$stages" "$scratch/earlier.map"; then skip="different conflict inputs"; fi
  if [[ -z $skip ]] && { [[ -L $path || ! -f $path ]] || [[ $(git hash-object --no-filters -- "$path") != "$(isolated rev-parse "$live_tree:$path")" ]]; }; then
    skip="worktree already edited"
  fi
  if [[ -z $skip ]]; then
    mode='' type='' blob=''
    read -r mode type blob _ < <(git ls-tree "$source_sha" -- "$path") || true
    read -r live_mode _ < <(isolated ls-tree "$live_tree" -- "$path")
    if [[ ${type:-} != blob || ${mode:-} != "$live_mode" ]] ||
      { [[ $live_mode == 100755 ]] && [[ ! -x $path ]]; } ||
      { [[ $live_mode == 100644 ]] && [[ -x $path ]]; }; then
      skip="earlier resolution removed the file or changed its mode"
    elif ! git diff --quiet "$merge" "$source_sha" -- "$path"; then
      skip="changed after the earlier merge"
    elif ! git cat-file blob "$blob" >"$scratch/resolution"; then
      die "Cannot read the earlier resolution of $path."
    elif grep -qE '^(<<<<<<<|>>>>>>>)( |$)' "$scratch/resolution"; then
      skip="earlier resolution has conflict markers"
    fi
  fi
  if [[ -n $skip ]]; then
    printf 'kept conflict\t%s\t%s\n' "$path" "$skip"
    continue
  fi
  printf '%s\t%s\n' "$path" "$source_sha" >>"$reused_log"
  cat "$scratch/resolution" >"$path"
  printf 'copied\t%s\n' "$path"
  copied=$((copied + 1))
done <"$scratch/index.map"
if [[ -f $reused_log ]]; then sort -u -o "$reused_log" "$reused_log"; fi
echo "Copied $copied resolutions from $source_branch ($source_sha); none are staged."
echo "Review each copied file against the new upstream, then git add it. Publication requires one"
echo "'Reviewed reused resolution: <path>' line per path in $reused_log."
