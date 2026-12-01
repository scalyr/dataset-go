#!/usr/bin/env bash
#
# Fails if a workflow that produces a "... result" check does not run on
# `merge_group`.
#
# Branch protection on main requires the "Unit Tests result", "Code Quality
# result" and "Stress Tests result" checks, and main merges through a merge
# queue. The queue builds its own merge commit (on a gh-readonly-queue/main/...
# branch) and waits for the required checks to report on that commit. A workflow
# that runs only on push/pull_request never reports there, so every queued PR
# sits in AWAITING_CHECKS until the queue drops it, and nothing merges at all,
# Dependabot PRs included.
#
# A workflow counts as producing a required check if it has a job whose `name:`
# ends in " result" (the stable gate names, see the `result` jobs).
#
# Usage: scripts/check-merge-group.sh [WORKFLOW_DIR]   (default .github/workflows)

set -euo pipefail

dir="${1:-.github/workflows}"
[[ -d "${dir}" ]] || {
  echo "check-merge-group: ${dir}: not a directory" >&2
  exit 2
}

shopt -s nullglob
files=("${dir}"/*.yaml "${dir}"/*.yml)
missing=0
for f in ${files[@]+"${files[@]}"}; do
  # A job-level name (4-space indent) ending in " result", optionally quoted.
  grep -Eq "^    name: *['\"]?.* result['\"]? *$" "${f}" || continue
  # `merge_group:` as a direct child of the top-level `on:` block.
  if ! awk '/^on:/{on=1; next} on && /^[^ #]/{on=0} on && /^  merge_group:/{found=1} END{exit !found}' "${f}"; then
    echo "check-merge-group: ${f} produces a required \"... result\" check but has no \`on: merge_group\` trigger" >&2
    missing=$((missing + 1))
  fi
done

if [[ ${missing} -gt 0 ]]; then exit 1; fi
echo "check-merge-group: ok (${#files[@]} workflow files checked)"
