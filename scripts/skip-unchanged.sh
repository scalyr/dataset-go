#!/usr/bin/env bash
# Copyright 2026 SentinelOne, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Decides whether a scheduled workflow run has anything to do. Run it from the
# repo root with the full history checked out.
#
# Usage: scripts/skip-unchanged.sh WORKFLOW_FILE PATH...
#
#   WORKFLOW_FILE  the file name under .github/workflows, e.g. unit-tests.yaml
#   PATH...        what can change the result of the run (git pathspecs)
#
# Prints lines for $GITHUB_OUTPUT:
#
#   changed=true|false
#   reason=<one sentence for the job summary>
#   matrix_key=<name suffix of the matrix artifact>   (only when MATRIX is set)
#
# Running an unchanged tree again finds nothing new, so a scheduled run is
# skipped when (a) no PATH differs from the commit of the last scheduled run of
# the same workflow on main that succeeded and (b), if MATRIX is given, the Go
# version matrix equals the one that run used. "Succeeded" is deliberate: a run
# that failed is not a baseline, so the same commit runs again the next night
# and the nightly stays red until the bug is fixed. A skipped run concludes
# success and so is a baseline too: it stands for the commit it skipped for.
#
# The matrix is read from the baseline run, which records it in the name of an
# artifact, go-matrix-<key> (see matrix_key below), so one list-artifacts call
# answers it and nothing has to be downloaded. The workflow uploads that
# artifact in every scheduled run, skipped or not. Until a baseline carries one
# (the first run after this was introduced, or after retention expired it) the
# answer is changed=true.
#
# It fails open: anything it cannot determine (no previous run, an API error,
# a baseline commit that is gone after a force-push or a clone without it, an
# unreadable matrix) answers changed=true, because a wasted night costs less
# than a missed one.
#
# gh and git errors stay on stderr, so the job log shows why a run went ahead
# to be safe (a token without `actions: read` answers 403, for example).
#
# Environment: EVENT_NAME (GITHUB_EVENT_NAME) and, for a scheduled run,
# GITHUB_REPOSITORY and GH_TOKEN. MATRIX is the Go matrix as JSON, e.g.
# ["1.24","1.25"] (scripts/go-versions.sh). Any event but a scheduled one always
# runs, without asking the API.

set -uo pipefail

if [[ $# -lt 2 ]]; then
  echo "usage: $0 WORKFLOW_FILE PATH..." >&2
  exit 2
fi
workflow="$1"
shift
paths=("$@")

# matrix_key: a JSON array of version strings becomes 1.24_1.25. Artifact names
# may not hold quotes, commas or brackets, hence not the JSON itself. Prints
# nothing when MATRIX is unset or is not a non-empty array of plain versions.
matrix_key() {
  [[ -n "${MATRIX:-}" ]] || return 0
  local key
  key=$(jq -r 'if type == "array" and length > 0 and all(type == "string") then join("_") else empty end' <<<"${MATRIX}" 2>/dev/null) || return 0
  if [[ "${key}" =~ ^[0-9A-Za-z._-]+$ ]]; then echo "${key}"; fi
}

key=$(matrix_key)

emit() {
  echo "changed=$1"
  echo "reason=$2"
  if [[ -n "${MATRIX:-}" ]]; then echo "matrix_key=${key}"; fi
}

if [[ "${EVENT_NAME:-}" != "schedule" ]]; then
  emit true "not a scheduled run, always runs"
  exit 0
fi

repo="${GITHUB_REPOSITORY:-}"
if [[ -z "${repo}" ]]; then
  emit true "no repository given, running to be safe"
  exit 0
fi

if ! last=$(gh api "repos/${repo}/actions/workflows/${workflow}/runs?branch=main&event=schedule&status=success&per_page=1" \
  --jq '.workflow_runs[0] | select(.) | "\(.head_sha) \(.id)"'); then
  emit true "could not read the previous runs, running to be safe"
  exit 0
fi

read -r base run_id <<<"${last}"
if [[ -z "${base}" ]]; then
  emit true "no earlier successful scheduled run"
  exit 0
fi
if [[ ! "${base}" =~ ^[0-9a-f]{40}$ ]] || ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  emit true "the commit of the last successful run (${base}) is not in this checkout"
  exit 0
fi

if ! diff=$(git diff --name-only "${base}" HEAD -- "${paths[@]}"); then
  emit true "could not compare with ${base}, running to be safe"
  exit 0
fi

if [[ -n "${diff}" ]]; then
  emit true "changed since ${base}: $(head -n 5 <<<"${diff}" | tr '\n' ' ')"
  exit 0
fi

if [[ -n "${MATRIX:-}" ]]; then
  if [[ -z "${key}" ]]; then
    emit true "the Go matrix is not a list of versions, running to be safe"
    exit 0
  fi
  if [[ ! "${run_id}" =~ ^[0-9]+$ ]]; then
    emit true "no run id for the last successful run, running to be safe"
    exit 0
  fi
  if ! names=$(gh api "repos/${repo}/actions/runs/${run_id}/artifacts?per_page=100" --jq '.artifacts[].name'); then
    emit true "could not read the artifacts of run ${run_id}, running to be safe"
    exit 0
  fi
  if ! grep -q '^go-matrix-' <<<"${names}"; then
    emit true "the last successful run ${run_id} recorded no Go matrix"
    exit 0
  fi
  if ! grep -qxF "go-matrix-${key}" <<<"${names}"; then
    emit true "the Go matrix changed since run ${run_id}: now ${key}, was $(grep '^go-matrix-' <<<"${names}" | head -n 1 | sed 's/^go-matrix-//')"
    exit 0
  fi
fi

emit false "no relevant change since ${base}, the commit of the last successful scheduled run${key:+, and the Go matrix is still ${key}}"
