#!/usr/bin/env bash
# Shared by the installed pre-push guard, trusted resolver and resume workflow.
# Reject renames from code, mode changes, links and submodules. In particular,
# T3-RESOLVER.md is executable guidance, not ordinary documentation.
sync_docs_only() {
  local changes row
  [[ $1 =~ ^[0-9a-f]{40}$ && $2 =~ ^[0-9a-f]{40}$ ]] || return 1
  git merge-base --is-ancestor "$1" "$2" || return 1
  [[ $1 != "$2" ]] || return 0
  changes=$(git diff-tree --no-renames --no-commit-id --raw --no-abbrev -r "$1" "$2") || return 1
  [[ -n $changes ]] || return 1
  while IFS= read -r row; do
    [[ $row =~ ^:(000000|100644)\ 100644\ [0-9a-f]+\ [0-9a-f]+\ [AM]$'\t'(AGENTS|README|fork/(AGENTS|README|features|rules|INSTALL|sync-and-release|upstream-work))\.md$ ]] || return 1
  done <<<"$changes"
}
