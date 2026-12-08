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
# Decides whether the nightly fuzz workflow (.github/workflows/fuzz.yaml) has
# anything to do. Run it from the repo root with the full history checked out.
# Prints two lines for $GITHUB_OUTPUT:
#
#   changed=true|false
#   reason=<one sentence for the job summary>
#
# Fuzzing an unchanged tree finds nothing new, so the scheduled run is skipped
# when no file that can change a fuzz result differs from the commit of the last
# scheduled run that succeeded. "Succeeded" is deliberate: a run that failed
# with a crasher is not a baseline, so the same commit is fuzzed again the next
# night and the nightly stays red until the bug is fixed (the fix is a change
# in the paths below, which is fuzzed in any case). A skipped run concludes
# success and so is a baseline too: it stands for the commit it skipped for.
#
# It fails open: anything it cannot determine (no previous run, an API error,
# a baseline commit that is gone after a force-push or a clone without it)
# answers changed=true, because a wasted night costs less than a missed one.
#
# gh and git errors stay on stderr, so the job log shows why a run fuzzed to be
# safe (a token without `actions: read` answers 403, for example).
#
# Environment: EVENT_NAME (GITHUB_EVENT_NAME) and, for a scheduled run,
# GITHUB_REPOSITORY and GH_TOKEN. A manual run always fuzzes.

set -uo pipefail

# What can change a fuzz result: the code and its corpus (pkg/, which holds
# pkg/*/testdata/fuzz/), shared helpers, the module files, the Makefile that
# maps targets to packages, the fuzz scripts and the workflow itself. Docs and
# the other workflows cannot.
paths=(pkg internal go.mod go.sum Makefile 'scripts/fuzz*' .github/workflows/fuzz.yaml)

emit() {
  echo "changed=$1"
  echo "reason=$2"
}

if [[ "${EVENT_NAME:-}" != "schedule" ]]; then
  emit true "manual run, always fuzzes"
  exit 0
fi

repo="${GITHUB_REPOSITORY:-}"
if [[ -z "${repo}" ]]; then
  emit true "no repository given, fuzzing to be safe"
  exit 0
fi

if ! base=$(gh api "repos/${repo}/actions/workflows/fuzz.yaml/runs?branch=main&event=schedule&status=success&per_page=1" \
  --jq '.workflow_runs[0].head_sha // empty'); then
  emit true "could not read the previous runs, fuzzing to be safe"
  exit 0
fi

if [[ -z "${base}" ]]; then
  emit true "no earlier successful scheduled run"
  exit 0
fi
if [[ ! "${base}" =~ ^[0-9a-f]{40}$ ]] || ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  emit true "the commit of the last successful run (${base}) is not in this checkout"
  exit 0
fi

if ! diff=$(git diff --name-only "${base}" HEAD -- "${paths[@]}"); then
  emit true "could not compare with ${base}, fuzzing to be safe"
  exit 0
fi

if [[ -z "${diff}" ]]; then
  emit false "no relevant change since ${base}, the commit of the last successful scheduled run"
else
  emit true "changed since ${base}: $(head -n 5 <<<"${diff}" | tr '\n' ' ')"
fi
