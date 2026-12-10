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
# Tests for scripts/check-stress-logs.sh. Runs offline against fixture log directories.
#
# Usage: scripts/check-stress-logs_test.sh

set -uo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
script="${repo}/scripts/check-stress-logs.sh"
work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT

passed=0
failed=0

pass() {
  passed=$((passed + 1))
  echo "ok   - $1"
}
fail() {
  failed=$((failed + 1))
  echo "FAIL - $1" >&2
  if [[ -n "${2:-}" ]]; then echo "       $2" >&2; fi
}

TAB=$'\t'
HEADER="i${TAB}Time${TAB}EvEnqueued${TAB}EvProcessed${TAB}EvBroken${TAB}EvDropped${TAB}Version"

# stats RATE : a Transfer Stats console line as examples/stress logs it.
stats() {
  printf '2026-12-09T20:51:03.289Z\tINFO\tclient/client.go:746\tTransfer Stats:\t{"bytesSentMB": 1.5, "successRate": %s, "processingS": 3.2}\n' "$1"
}

# tsv FILE PROCESSED BROKEN DROPPED : a per-second TSV with a first partial row and a last row.
tsv() {
  {
    echo "${HEADER}"
    printf '0\t1\t10\t5\t0\t0\t0.21.0\n'
    printf '1\t2\t10\t%s\t%s\t%s\t0.21.0\n' "$2" "$3" "$4"
  } >"$1"
}

# new_dir NAME : a fully healthy fixture for 100 events; prints its path.
new_dir() {
  local dir="${work}/$1"
  mkdir -p "${dir}"
  {
    stats 0.5
    stats 1
  } >"${dir}/out-100-100.log"
  {
    stats 1
    stats 1
  } >"${dir}/out-100--1.log"
  tsv "${dir}/log-0.21.0-1.log" 100 0 0
  tsv "${dir}/log-0.21.0-2.log" 100 0 0
  echo "${dir}"
}

# run DIR [EVENTS] : runs the script, captures output and exit code.
run() {
  out=$("${script}" "$1" "${2-100}" 2>&1)
  rc=$?
}

# expect NAME WANT_FAIL(0|1) PATTERN : asserts success (0) or failure (1), and that the output has PATTERN.
expect() {
  local name="$1" want_fail="$2" pattern="$3"
  if { [[ ${want_fail} -eq 1 && ${rc} -ne 0 ]] || [[ ${want_fail} -eq 0 && ${rc} -eq 0 ]]; } && [[ "${out}" == *${pattern}* ]]; then
    pass "${name}"
  else
    fail "${name}" "rc=${rc} out=${out}"
  fi
}

# --- happy path ---
d=$(new_dir ok)
run "${d}"
expect "healthy logs pass" 0 "stress logs OK"

# --- edge: an early successRate 1 line does not count, only the last one ---
d=$(new_dir last-line)
{
  stats 1
  stats 0.5
} >"${d}/out-100-100.log"
run "${d}"
expect "an early successRate 1 does not hide a bad final line" 1 "out-100-100.log is not"
d=$(new_dir rate-10)
{
  stats 1
  stats 10
} >"${d}/out-100--1.log"
run "${d}"
expect "successRate 10 is not 1" 1 "out-100--1.log"
d=$(new_dir json-close)
printf 'Transfer Stats:\t{"successRate": 1}\n' >"${d}/out-100-100.log"
run "${d}"
expect "successRate as the last JSON field is accepted" 0 "stress logs OK"
d=$(new_dir other-lines)
{
  stats 1
  echo "later unrelated line"
} >"${d}/out-100-100.log"
run "${d}"
expect "lines after the last Transfer Stats are ignored" 0 "stress logs OK"

# --- edge: another event count ---
d="${work}/other-events"
mkdir -p "${d}"
stats 1 >"${d}/out-7-7.log"
stats 1 >"${d}/out-7--1.log"
tsv "${d}/log-a.log" 7 0 0
tsv "${d}/log-b.log" 7 0 0
run "${d}" 7
expect "EVENTS selects the file names and the expected count" 0 "7 events"

# --- sad: missing or empty console logs ---
d=$(new_dir no-out)
rm "${d}/out-100--1.log"
run "${d}"
expect "a missing console log fails" 1 "none"
d=$(new_dir empty-out)
: >"${d}/out-100-100.log"
run "${d}"
expect "an empty console log fails" 1 "none"
d=$(new_dir empty-dir)
rm "${d:?}/"*
run "${d}"
expect "no files at all fails" 1 "none"

# --- sad: the TSV ---
d=$(new_dir no-tsv)
rm "${d:?}"/log-*.log
run "${d}"
expect "no log-*.log fails" 1 "found 0"
d=$(new_dir one-tsv)
rm "${d}/log-0.21.0-2.log"
run "${d}"
expect "one log-*.log fails" 1 "found 1"
d=$(new_dir empty-tsv)
: >"${d}/log-0.21.0-2.log"
run "${d}"
expect "an empty log-*.log fails" 1 "log-0.21.0-2.log"
d=$(new_dir header-only)
echo "${HEADER}" >"${d}/log-0.21.0-2.log"
run "${d}"
expect "a header-only log-*.log fails" 1 "log-0.21.0-2.log"
d=$(new_dir broken)
tsv "${d}/log-0.21.0-1.log" 100 1 0
run "${d}"
expect "EvBroken above 0 fails" 1 "events lost"
d=$(new_dir dropped)
tsv "${d}/log-0.21.0-2.log" 100 0 3
run "${d}"
expect "EvDropped above 0 fails" 1 "events lost"
d=$(new_dir short)
tsv "${d}/log-0.21.0-1.log" 99 0 0
run "${d}"
expect "fewer processed events than expected fails" 1 "not all processed"

# --- sad: arguments ---
for bad in "abc" "0" "-1"; do
  d=$(new_dir "bad-${bad}")
  run "${d}" "${bad}"
  expect "rejects EVENTS '${bad}'" 1 "Usage"
done
out=$("${script}" a b c 2>&1)
rc=$?
expect "rejects a third argument" 1 "Usage"

# --- seam: the line the client logs is the one the script parses ---
if grep -q '"Transfer Stats:"' "${repo}/pkg/client/client.go" && grep -q 'zap.Float64("successRate"' "${repo}/pkg/client/client.go"; then
  pass "client.go still logs Transfer Stats with a successRate field"
else
  fail "client.go still logs Transfer Stats with a successRate field"
fi

# --- conformance: the TSV columns the script reads exist in the stress writer ---
for col in EvProcessed EvBroken EvDropped; do
  if grep -rq "${col}" "${repo}/examples/stress/"*.go "${repo}/pkg/"; then
    pass "the stress TSV has column ${col}"
  else
    fail "the stress TSV has column ${col}"
  fi
done

# --- conformance: CI runs this script after the stress steps, with the events they use ---
wf="${repo}/.github/workflows/stress-tests.yaml"
events=$(grep -ho 'run-stress-test\.sh [0-9][0-9]*' "${wf}" | awk '{print $2}' | sort -u)
# Match the step's own run line (the script name is also in the skip-path list), with the stress steps' count.
if [[ -n "${events}" && "${events}" != *$'\n'* ]] && grep -qE "^ +run: \./scripts/check-stress-logs\.sh examples/stress ${events}\$" "${wf}"; then
  pass "a stress-tests.yaml step runs check-stress-logs.sh with the event count of the stress steps"
else
  fail "a stress-tests.yaml step runs check-stress-logs.sh with the event count of the stress steps" "events=${events}"
fi

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
