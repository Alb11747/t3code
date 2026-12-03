#!/bin/sh
set -eu

if [ "${1-}" = --install ]; then
  common_dir=$(git rev-parse --path-format=absolute --git-common-dir)
  mkdir -p "$common_dir/hooks"
  cp "$0" "$common_dir/hooks/t3-takeover-guard"
  git config --local hook.t3-takeover-guard.command 'sh "$(git rev-parse --path-format=absolute --git-common-dir)/hooks/t3-takeover-guard"'
  git config --local hook.t3-takeover-guard.event pre-push
  exit 0
fi

if [ "${T3_ALLOW_TAKEOVER_PUSH-}" = 1 ]; then
  printf '%s\n' 'T3 takeover guard: explicit override is active.' >&2
  exit 0
fi

refuse() {
  printf 'T3 takeover guard: %s\n' "$1" >&2
  printf '%s\n' 'Human override for one push: set T3_ALLOW_TAKEOVER_PUSH=1.' >&2
  exit 1
}

remote_url=$(printf '%s' "$2" | tr '[:upper:]' '[:lower:]')
while read -r local_ref local_oid remote_ref remote_oid; do
  case "$remote_ref" in
    refs/heads/*) branch=${remote_ref#refs/heads/} ;;
    *) continue ;;
  esac

  case "$remote_url:$branch" in
    https://github.com/alb11747/t3code:main|https://github.com/alb11747/t3code.git:main|\
    git@github.com:alb11747/t3code:main|git@github.com:alb11747/t3code.git:main|\
    ssh://git@github.com/alb11747/t3code:main|ssh://git@github.com/alb11747/t3code.git:main)
      continue ;;
  esac

  if ! prs=$(gh pr list -R pingdotgg/t3code --head "$branch" --state open --limit 100 \
    --json number,labels,headRepositoryOwner \
    --jq '.[] | select((.headRepositoryOwner.login | ascii_downcase) == "alb11747") | select(any(.labels[]; .name == "takeover:in-progress")) | .number'); then
    refuse "could not check upstream PRs for $branch. Check GitHub CLI access with gh auth status."
  fi
  for pr in $prs; do
    refuse "push to $branch refused because https://github.com/pingdotgg/t3code/pull/$pr has the takeover:in-progress label."
  done
done
