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
# Tests for scripts/repeat-collector-e2e.sh, with a fake run-collector-e2e.sh
# (E2E_RUNNER) that logs each call and writes one results line.
#
# Usage: scripts/repeat-collector-e2e_test.sh

set -uo pipefail

script="$(cd "$(dirname "$0")" && pwd)/repeat-collector-e2e.sh"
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

# The fake names a call after its E2E_OUT's last component (this or main),
# counts the calls of each, and fails the call FAKE_FAIL_<BUILD>=N, writing no
# results when FAKE_NO_RESULTS is set too.
cat >"${work}/fake-run" <<'EOF'
#!/usr/bin/env bash
build="${E2E_OUT##*/}"
n=$(($(cat "${CALL_LOG}.${build}" 2>/dev/null || echo 0) + 1))
echo "${n}" >"${CALL_LOG}.${build}"
echo "${build} ${n} args=$* prebuilt=${E2E_PREBUILT} ref=${CONTRIB_REF:-} repo=${CONTRIB_REPO:-} dgo=${DATASET_GO_DIR:-}" >>"${CALL_LOG}"
fail_at="${FAKE_FAIL_THIS:-0}"
[[ "${build}" == this ]] || fail_at="${FAKE_FAIL_MAIN:-0}"
if [[ "${fail_at}" -eq "${n}" ]]; then
  [[ -n "${FAKE_NO_RESULTS:-}" ]] && exit 1
  echo "{\"build\":\"${build}\",\"n\":${n},\"verdict\":\"fail\"}" >"${E2E_OUT}/results.jsonl"
  exit 1
fi
echo "{\"build\":\"${build}\",\"n\":${n},\"verdict\":\"pass\"}" >"${E2E_OUT}/results.jsonl"
[[ "${FAKE_GARBAGE:-0}" -ne "${n}" || "${build}" != this ]] || echo "not json" >>"${E2E_OUT}/results.jsonl"
EOF
chmod +x "${work}/fake-run"

# setup [MAIN_DIR_NAME] : fresh this/ and main/ outputs with fake binaries
setup() {
  rm -rf "${work}/this" "${work}/${1:-main}" "${work}/calls.log"*
  mkdir -p "${work}/this/bin" "${work}/${1:-main}/bin"
  : >"${work}/this/bin/otelcol-e2e"
  : >"${work}/${1:-main}/bin/otelcol-e2e"
  chmod +x "${work}/this/bin/otelcol-e2e" "${work}/${1:-main}/bin/otelcol-e2e"
  : >"${work}/calls.log"
}

# repeat ARGS... : sets out, rc, order (the builds called, in order), all, main
repeat() {
  out=$(E2E_RUNNER="${work}/fake-run" CALL_LOG="${work}/calls.log" "${script}" "$@" 2>&1)
  rc=$?
  order=$(awk '{ printf "%s%s", sep, $1; sep = " " }' "${work}/calls.log")
  all=$(cat "${work}/this/results-all.jsonl" 2>/dev/null)
  main=$(cat "${work}/this/results-main.jsonl" 2>/dev/null)
}

# --- happy: both builds alternate, every result lands in its file ---
setup
MAIN_DATASET_GO_DIR="${work}/dgo main" MAIN_CONTRIB_REPO=https://example.com/up/contrib.git \
  repeat 3 "${work}/this" "${work}/main" -- --events 5
if [[ ${rc} -eq 0 && "${order}" == "this main main this this main" ]]; then
  pass "the builds alternate: this/main, main/this, this/main"
else
  fail "the builds alternate: this/main, main/this, this/main" "rc=${rc} order=${order} out=${out}"
fi
if [[ "$(grep -c '"build":"this"' <<<"${all}")" == 3 && "$(grep -c '"build":"main"' <<<"${main}")" == 3 &&
  "${all}" != *'"main"'* && "${main}" != *'"this"'* ]]; then
  pass "each build's results of every repeat go to its own file"
else
  fail "each build's results of every repeat go to its own file" "all=${all} main=${main}"
fi
calls=$(cat "${work}/calls.log")
if grep -qxF "main 1 args=--events 5 prebuilt=${work}/main/bin ref=main repo=https://example.com/up/contrib.git dgo=${work}/dgo main" <<<"${calls}" &&
  grep -qxF "this 1 args=--events 5 prebuilt=${work}/this/bin ref= repo= dgo=" <<<"${calls}"; then
  pass "main runs as contrib main from MAIN_*, the build under test as given, both with the run arguments"
else
  fail "main runs as contrib main from MAIN_*, the build under test as given, both with the run arguments" "calls=${calls}"
fi
if [[ "${out}" == *"::group::repeat 2: main"* && "${out}" == *"::endgroup::"* ]]; then
  pass "each run is a log group named after its repeat and build"
else
  fail "each run is a log group named after its repeat and build" "out=${out}"
fi

# --- edge: without a main build only the build under test runs ---
setup
repeat 2 "${work}/this"
if [[ ${rc} -eq 0 && "${order}" == "this this" && -f "${work}/this/results-main.jsonl" && -z "${main}" ]]; then
  pass "without MAIN_OUT only the build under test runs, and results-main.jsonl is empty"
else
  fail "without MAIN_OUT only the build under test runs, and results-main.jsonl is empty" "rc=${rc} order=${order}"
fi
setup
rm "${work}/main/bin/otelcol-e2e"
repeat 2 "${work}/this" "${work}/main" -- --events 5
if [[ ${rc} -eq 0 && "${order}" == "this this" && "${out}" == *"otelcol-e2e is missing, so nothing is compared"* ]]; then
  pass "a MAIN_OUT without a collector (its build failed) is skipped with a note"
else
  fail "a MAIN_OUT without a collector (its build failed) is skipped with a note" "rc=${rc} order=${order} out=${out}"
fi
setup "main dir"
repeat 1 "${work}/this" "${work}/main dir"
if [[ ${rc} -eq 0 && "${order}" == "this main" ]] && grep -qF "prebuilt=${work}/main dir/bin " "${work}/calls.log"; then
  pass "one repeat runs each build once, also from a path with a space"
else
  fail "one repeat runs each build once, also from a path with a space" "rc=${rc} order=${order}"
fi

# --- sad: a failing build under test fails at once ---
setup
FAKE_FAIL_THIS=2 repeat 3 "${work}/this" "${work}/main"
if [[ ${rc} -ne 0 && "${order}" == "this main main this" && "${out}" == *"the build under test failed in repeat 2"* &&
  "$(grep -c '"verdict":"fail"' <<<"${all}")" == 1 ]]; then
  pass "a failing build under test stops every repeat at once, and its results are kept"
else
  fail "a failing build under test stops every repeat at once, and its results are kept" "rc=${rc} order=${order} out=${out}"
fi
setup
FAKE_FAIL_THIS=1 repeat 3 "${work}/this" "${work}/main"
if [[ ${rc} -ne 0 && "${order}" == "this" ]]; then
  pass "a build under test failing first runs nothing after it, not even main in the same repeat"
else
  fail "a build under test failing first runs nothing after it, not even main in the same repeat" "rc=${rc} order=${order}"
fi

# --- sad: a failing main warns, is not run again, and does not fail the job ---
setup
FAKE_FAIL_MAIN=1 repeat 3 "${work}/this" "${work}/main"
if [[ ${rc} -eq 0 && "${order}" == "this main this this" &&
  "${out}" == *"::warning::dataset-go main with contrib main failed in repeat 1; it is not run again"* &&
  "$(grep -c . <<<"${main}")" == 1 ]]; then
  pass "a failing main is warned about, dropped from later repeats, and the job passes"
else
  fail "a failing main is warned about, dropped from later repeats, and the job passes" "rc=${rc} order=${order} out=${out}"
fi

# --- edge: a run that dies before its results does not re-append the last repeat's ---
setup
FAKE_FAIL_MAIN=2 FAKE_NO_RESULTS=1 repeat 3 "${work}/this" "${work}/main"
if [[ ${rc} -eq 0 && "$(grep -c . <<<"${main}")" == 1 && "$(grep -c . <<<"${all}")" == 3 ]]; then
  pass "a run without results adds none, not the previous repeat's again"
else
  fail "a run without results adds none, not the previous repeat's again" "rc=${rc} main=${main} all=${all}"
fi
setup
echo stale >"${work}/this/results-all.jsonl"
echo stale >"${work}/this/results-main.jsonl"
repeat 1 "${work}/this" "${work}/main"
if [[ "${all}" != *stale* && "${main}" != *stale* ]]; then
  pass "results files from an earlier invocation are started afresh"
else
  fail "results files from an earlier invocation are started afresh" "all=${all} main=${main}"
fi

# --- conformance: every results line written is the runner's JSON ---
setup
repeat 2 "${work}/this" "${work}/main"
if jq -e -s 'length == 2 and all(.[]; .build == "this")' "${work}/this/results-all.jsonl" >/dev/null &&
  jq -e -s 'length == 2 and all(.[]; .build == "main")' "${work}/this/results-main.jsonl" >/dev/null; then
  pass "the results files are JSON lines from the runner"
else
  fail "the results files are JSON lines from the runner" "all=${all} main=${main}"
fi

# --- conformance: every line gets its repeat number, and the edges of REPEAT work ---
setup
repeat 20 "${work}/this" "${work}/main"
if [[ ${rc} -eq 0 ]] && jq -e -s 'map(.repeat) == [range(1; 21)]' "${work}/this/results-all.jsonl" >/dev/null &&
  jq -e -s 'map(.repeat) == [range(1; 21)] and all(.[]; .n == .repeat)' "${work}/this/results-main.jsonl" >/dev/null; then
  pass "REPEAT=20 runs 20 repeats, each line numbered with its repeat"
else
  fail "REPEAT=20 runs 20 repeats, each line numbered with its repeat" "rc=${rc} out=${out}"
fi

# --- sad: results that are not JSON lines are warned about, and the job goes on ---
setup
FAKE_GARBAGE=2 repeat 3 "${work}/this" "${work}/main"
if [[ ${rc} -eq 0 && "${out}" == *"::warning::the this results of repeat 2 are not all JSON lines"* ]] &&
  jq -e -s 'map(.repeat) == [1, 2, 3]' "${work}/this/results-all.jsonl" >/dev/null; then
  pass "a results file with a bad line keeps the lines before it, with a warning"
else
  fail "a results file with a bad line keeps the lines before it, with a warning" "rc=${rc} out=${out} all=${all}"
fi

# --- sad: bad arguments fail before anything runs ---
setup
for case in \
  "|usage:" \
  "3|usage:" \
  "0 ${work}/this|REPEAT must be 1 to 20, got '0'" \
  "21 ${work}/this|REPEAT must be 1 to 20, got '21'" \
  "100 ${work}/this|REPEAT must be 1 to 20, got '100'" \
  "07 ${work}/this|REPEAT must be 1 to 20, got '07'" \
  "abc ${work}/this|REPEAT must be 1 to 20, got 'abc'" \
  "-1 ${work}/this|REPEAT must be 1 to 20, got '-1'" \
  "2 ${work}/nowhere|${work}/nowhere/bin/otelcol-e2e is missing" \
  "2 ${work}/this ${work}/main --events|expected -- before the arguments"; do
  args="${case%%|*}" want="${case#*|}"
  read -r -a argv <<<"${args}"
  : >"${work}/calls.log"
  repeat ${argv[@]+"${argv[@]}"}
  if [[ ${rc} -ne 0 && "${out}" == *"${want}"* && -z "${order}" ]]; then
    pass "'${args//${work}\//}' fails with '${want//${work}\//}' and runs nothing"
  else
    fail "'${args//${work}\//}' fails with '${want//${work}\//}' and runs nothing" "rc=${rc} out=${out} order=${order}"
  fi
done

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
