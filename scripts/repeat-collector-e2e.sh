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
# Runs scripts/run-collector-e2e.sh REPEAT times on prebuilt collectors: the
# build under test and, when MAIN_OUT holds one, the build of dataset-go main
# with contrib main, back to back in alternating order (this/main, main/this),
# so that a slower or faster spell of a shared machine hits both alike. The
# Collector E2E workflow runs it; scripts/compare-collector-e2e.sh compares
# the results.
#
# Usage: scripts/repeat-collector-e2e.sh REPEAT THIS_OUT [MAIN_OUT] [-- RUN_ARGS...]
#   REPEAT   - 1 to 20 (the workflow's timeout is sized for 20)
#   THIS_OUT - the E2E_OUT of the build under test (its binaries in bin/)
#   MAIN_OUT - the E2E_OUT of the main build; without bin/otelcol-e2e in it,
#              only the build under test runs
#   RUN_ARGS - passed on to run-collector-e2e.sh, e.g. --events 200000
#
# Writes THIS_OUT/results-all.jsonl and THIS_OUT/results-main.jsonl, the
# results of every repeat, each line with its "repeat" number added (the logs
# in THIS_OUT and MAIN_OUT are the last repeat's). Exits non-zero only when the build under test
# failed, and then at once: the job has failed, and further runs would only
# delay the summary. When the main build fails, it prints a GitHub warning and
# is not run again, as each failing run can wait out E2E_TIMEOUT_S.
#
# Environment:
#   MAIN_DATASET_GO_DIR, MAIN_CONTRIB_REPO - what the main build was built from,
#                  for its results (default: unset, as for the build under test)
#   E2E_RUNNER   - the script to run (default: run-collector-e2e.sh next to this
#                  one; tests use a fake)

set -euo pipefail

die() {
  echo "repeat-collector-e2e: $*" >&2
  exit 1
}

[[ $# -ge 2 ]] || die "usage: $0 REPEAT THIS_OUT [MAIN_OUT] [-- RUN_ARGS...]"
repeat="$1" this_out="$2"
shift 2
main_out=""
if [[ $# -gt 0 && "$1" != -- ]]; then
  main_out="$1"
  shift
fi
if [[ $# -gt 0 ]]; then
  [[ "$1" == -- ]] || die "expected -- before the arguments for run-collector-e2e.sh, got '$1'"
  shift
fi
[[ "${repeat}" =~ ^([1-9]|1[0-9]|20)$ ]] || die "REPEAT must be 1 to 20, got '${repeat}'"
command -v jq >/dev/null || die "jq is needed to number the results"
[[ -x "${this_out}/bin/otelcol-e2e" ]] || die "${this_out}/bin/otelcol-e2e is missing; build it first"
runner="${E2E_RUNNER:-$(cd "$(dirname "$0")" && pwd -P)/run-collector-e2e.sh}"

compare=false
if [[ -n "${main_out}" && -x "${main_out}/bin/otelcol-e2e" ]]; then
  compare=true
elif [[ -n "${main_out}" ]]; then
  echo "${main_out}/bin/otelcol-e2e is missing, so nothing is compared"
fi

: >"${this_out}/results-all.jsonl"
: >"${this_out}/results-main.jsonl"

# run_build this|main R : one run-collector-e2e.sh; its results are appended,
# and a stale results.jsonl from the previous repeat never is.
run_build() {
  local build="$1" r="$2" out="${this_out}" rc=0
  shift 2
  [[ "${build}" == main ]] && out="${main_out}"
  rm -f "${out}/results.jsonl"
  echo "::group::repeat ${r}: ${build}"
  if [[ "${build}" == this ]]; then
    E2E_OUT="${out}" E2E_PREBUILT="${out}/bin" "${runner}" "$@" || rc=$?
  else
    local vars=(CONTRIB_REF=main "E2E_OUT=${out}" "E2E_PREBUILT=${out}/bin")
    [[ -z "${MAIN_DATASET_GO_DIR:-}" ]] || vars+=("DATASET_GO_DIR=${MAIN_DATASET_GO_DIR}")
    [[ -z "${MAIN_CONTRIB_REPO:-}" ]] || vars+=("CONTRIB_REPO=${MAIN_CONTRIB_REPO}")
    env "${vars[@]}" "${runner}" "$@" || rc=$?
  fi
  echo "::endgroup::"
  local all="${this_out}/results-all.jsonl"
  [[ "${build}" == main ]] && all="${this_out}/results-main.jsonl"
  if [[ -f "${out}/results.jsonl" ]]; then
    jq -c --argjson r "${r}" '. + {repeat: $r}' "${out}/results.jsonl" >>"${all}" ||
      echo "::warning::the ${build} results of repeat ${r} are not all JSON lines; only those before the first bad one are kept"
  fi
  return "${rc}"
}

for r in $(seq "${repeat}"); do
  order=(this main)
  [[ $((r % 2)) -eq 1 ]] || order=(main this)
  for build in "${order[@]}"; do
    [[ "${build}" == this ]] || ${compare} || continue
    if [[ "${build}" == this ]]; then
      run_build this "${r}" "$@" || die "the build under test failed in repeat ${r}"
    elif ! run_build main "${r}" "$@"; then
      echo "::warning::dataset-go main with contrib main failed in repeat ${r}; it is not run again"
      compare=false
    fi
  done
done
