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
# Tests for scripts/compare-collector-e2e.sh, on hand-written results files.
#
# Usage: scripts/compare-collector-e2e_test.sh

set -uo pipefail

script="$(cd "$(dirname "$0")" && pwd)/compare-collector-e2e.sh"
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

# line INPUT SCENARIO VERDICT EVENTS_PER_S CPU_MS RSS_KB [REQUESTS] : one results line
line() {
  printf '{"input":"%s","scenario":"%s","verdict":"%s","events_per_s":%s,"collector_cpu_ms":%s,"collector_peak_rss_kb":%s,"requests":%s,"bytes_compressed":3145728}\n' \
    "$1" "$2" "$3" "$4" "$5" "$6" "${7:-40}"
}

# compare BASE NEW [LABELS...] : sets out and rc
compare() {
  out=$("${script}" "$@" 2>&1)
  rc=$?
}

# row RUN METRIC : the table row of one run and metric
row() { grep -F "| $1 | $2 |" <<<"${out}"; }

# --- happy: medians, the change, and better or worse beyond the noise ---
# Five runs a side: fewer never name a change (below).
for i in 0 1 2 3 4; do line filelog delivery pass $((59000 + i * 1000)) $((3990 + i * 10)) 204800; done >"${work}/base.jsonl"
for i in 0 1 2 3 4; do line filelog delivery pass $((69000 + i * 1000)) $((4990 + i * 10)) 102400; done >"${work}/new.jsonl"
compare "${work}/base.jsonl" "${work}/new.jsonl" main PR
if [[ ${rc} -eq 0 && "$(row filelog-delivery events/s)" == "| filelog-delivery | events/s | 61000 | 71000 | +16.4% better | 6.6% | 5 / 5 |" ]]; then
  pass "higher events/s beyond the noise is better, from the medians"
else
  fail "higher events/s beyond the noise is better, from the medians" "rc=${rc} out=${out}"
fi
if [[ "$(row filelog-delivery "collector CPU s")" == "| filelog-delivery | collector CPU s | 4.01 | 5.01 | +24.9% worse | 1% | 5 / 5 |" ]]; then
  pass "more collector CPU beyond the noise is worse, in seconds"
else
  fail "more collector CPU beyond the noise is worse, in seconds" "out=${out}"
fi
if [[ "$(row filelog-delivery "collector peak RSS MB")" == "| filelog-delivery | collector peak RSS MB | 200 | 100 | -50% better | 0% | 5 / 5 |" ]]; then
  pass "less peak RSS is better, in MB"
else
  fail "less peak RSS is better, in MB" "out=${out}"
fi
if [[ "$(row filelog-delivery requests)" == "| filelog-delivery | requests | 40 | 40 | 0% | 0% | 5 / 5 |" &&
  "$(row filelog-delivery "compressed MB")" == "| filelog-delivery | compressed MB | 3 | 3 | 0% | 0% | 5 / 5 |" ]]; then
  pass "an unchanged metric is 0% with no verdict"
else
  fail "an unchanged metric is 0% with no verdict" "out=${out}"
fi

# --- edge: a change within the noise gets no verdict ---
{
  line otlp delivery pass 50000 4000 204800
  line otlp delivery pass 60000 4000 204800
} >"${work}/noisy-base.jsonl"
{
  line otlp delivery pass 56000 4000 204800
  line otlp delivery pass 58000 4000 204800
} >"${work}/noisy-new.jsonl"
compare "${work}/noisy-base.jsonl" "${work}/noisy-new.jsonl"
# base median 55000, spread 10000/55000 = 18.2% (new: 3.5%); change +3.6%
if [[ ${rc} -eq 0 && "$(row otlp-delivery events/s)" == "| otlp-delivery | events/s | 55000 | 57000 | +3.6% | 18.2% | 2 / 2 |" ]]; then
  pass "a change within the noise has no verdict, and an even count takes the mean of the middle two"
else
  fail "a change within the noise has no verdict, and an even count takes the mean of the middle two" "rc=${rc} out=${out}"
fi
if [[ "${out}" == *"| run | metric | base | new | change | noise | passing runs |"* ]]; then
  pass "the labels default to base and new"
else
  fail "the labels default to base and new" "out=${out}"
fi

# --- edge: with 2 to 4 runs a side the noise is shown, but no change is named ---
for n in 2 3 4; do
  for i in $(seq "${n}"); do line filelog delivery pass $((60000 + i * 10)) 4000 204800; done >"${work}/few-base.jsonl"
  for i in $(seq "${n}"); do line filelog delivery pass $((90000 + i * 10)) 4000 204800; done >"${work}/few-new.jsonl"
  compare "${work}/few-base.jsonl" "${work}/few-new.jsonl"
  r=$(row filelog-delivery events/s)
  if [[ ${rc} -eq 0 && "${r}" == "| filelog-delivery | events/s | "*" | +50% | 0% | ${n} / ${n} |" ]]; then
    pass "${n} runs a side: a +50% change beyond the noise is not named"
  else
    fail "${n} runs a side: a +50% change beyond the noise is not named" "rc=${rc} row=${r}"
  fi
done
# Five on one side and four on the other is still too few.
for i in 0 1 2 3 4; do line filelog delivery pass $((60000 + i * 10)) 4000 204800; done >"${work}/five.jsonl"
compare "${work}/five.jsonl" "${work}/few-new.jsonl"
if [[ ${rc} -eq 0 && "$(row filelog-delivery events/s)" == *"| +50% | 0.1% | 5 / 4 |" ]]; then
  pass "5 runs on one side and 4 on the other name no change"
else
  fail "5 runs on one side and 4 on the other name no change" "rc=${rc} out=${out}"
fi

# --- edge: one passing run on a side gives no noise estimate, so even a big change is not named ---
line filelog delivery pass 60000 4000 204800 >"${work}/one-base.jsonl"
line filelog delivery pass 90000 4000 204800 >"${work}/one-new.jsonl"
compare "${work}/one-base.jsonl" "${work}/one-new.jsonl"
if [[ ${rc} -eq 0 && "$(row filelog-delivery events/s)" == "| filelog-delivery | events/s | 60000 | 90000 | +50% | – | 1 / 1 |" ]]; then
  pass "with one run per side the noise is a dash and no change is named"
else
  fail "with one run per side the noise is a dash and no change is named" "rc=${rc} out=${out}"
fi

# --- edge: a metric missing on one side (no /proc) shows a dash, not a change ---
line filelog delivery pass 60000 null null >"${work}/noproc.jsonl"
compare "${work}/base.jsonl" "${work}/noproc.jsonl"
if [[ ${rc} -eq 0 && "$(row filelog-delivery "collector CPU s")" == "| filelog-delivery | collector CPU s | 4.01 | – | – | – | 5 / 1 |" ]]; then
  pass "a metric without values on one side has a dash"
else
  fail "a metric without values on one side has a dash" "rc=${rc} out=${out}"
fi
line filelog delivery pass 60000 null null >"${work}/noproc2.jsonl"
compare "${work}/noproc.jsonl" "${work}/noproc2.jsonl"
if [[ ${rc} -eq 0 && "${out}" != *"collector CPU s"* && "$(row filelog-delivery events/s)" == *"| 0% |"* ]]; then
  pass "a metric without values on either side has no row"
else
  fail "a metric without values on either side has no row" "rc=${rc} out=${out}"
fi

# --- edge: failed runs are not counted, and are named; a run on one side only ---
{
  line filelog delivery pass 60000 4000 204800
  line filelog delivery fail 1 99999 999999
} >"${work}/fail-base.jsonl"
{
  line filelog delivery pass 60000 4000 204800
  line otlp outage fail 1 1 1
} >"${work}/fail-new.jsonl"
compare "${work}/fail-base.jsonl" "${work}/fail-new.jsonl" main PR
if [[ ${rc} -eq 0 && "$(row filelog-delivery events/s)" == "| filelog-delivery | events/s | 60000 | 60000 | 0% | – | 1 / 1 |" &&
  "${out}" == *"filelog-delivery: 1 of 2 runs failed in main and are not counted."* &&
  "${out}" == *"otlp-outage: 1 of 1 runs failed in PR and are not counted."* && "${out}" != *"| otlp-outage |"* ]]; then
  pass "failed runs are left out of the medians and listed below the table"
else
  fail "failed runs are left out of the medians and listed below the table" "rc=${rc} out=${out}"
fi
line otlp delivery pass 50000 4000 204800 >"${work}/other.jsonl"
compare "${work}/base.jsonl" "${work}/other.jsonl"
if [[ ${rc} -eq 0 && "$(row otlp-delivery events/s)" == "| otlp-delivery | events/s | – | 50000 | – | – | 0 / 1 |" &&
  "$(row filelog-delivery events/s)" == "| filelog-delivery | events/s | 61000 | – | – | – | 5 / 0 |" ]]; then
  pass "a run on one side only has dashes for the other"
else
  fail "a run on one side only has dashes for the other" "rc=${rc} out=${out}"
fi

# --- edge: one request more is timing, not a change; two are named ---
# As seen in an A/A run: main at 6 requests in all five runs, the other at 7, 7, 7, 6, 6.
for i in 1 2 3 4 5; do line otlp delivery pass 25000 2000 150000 6; done >"${work}/req-base.jsonl"
for r in 7 7 7 6 6; do line otlp delivery pass 25000 2000 150000 "${r}"; done >"${work}/req-one.jsonl"
for r in 8 8 8 8 8; do line otlp delivery pass 25000 2000 150000 "${r}"; done >"${work}/req-two.jsonl"
compare "${work}/req-base.jsonl" "${work}/req-one.jsonl"
one=$(row otlp-delivery requests)
compare "${work}/req-base.jsonl" "${work}/req-two.jsonl"
two=$(row otlp-delivery requests)
if [[ "${one}" == "| otlp-delivery | requests | 6 | 7 | +16.7% | 14.3% | 5 / 5 |" &&
  "${two}" == "| otlp-delivery | requests | 6 | 8 | +33.3% worse | 0% | 5 / 5 |" ]]; then
  pass "a change of one request is not named, one of two is"
else
  fail "a change of one request is not named, one of two is" "one=${one} two=${two}"
fi

# --- edge: a change that rounds to zero is 0%, never -0% ---
printf '{"input":"filelog","scenario":"delivery","verdict":"pass","bytes_compressed":3145000}\n' >"${work}/tiny.jsonl"
compare "${work}/base.jsonl" "${work}/tiny.jsonl"
if [[ ${rc} -eq 0 && "$(row filelog-delivery "compressed MB")" == "| filelog-delivery | compressed MB | 3 | 3 | 0% | – | 5 / 1 |" ]]; then
  pass "a change that rounds to zero is 0%"
else
  fail "a change that rounds to zero is 0%" "rc=${rc} out=${out}"
fi

# --- edge: a zero base median gives no percentage instead of a division by zero ---
line filelog delivery pass 0 4000 204800 >"${work}/zero.jsonl"
compare "${work}/zero.jsonl" "${work}/new.jsonl"
if [[ ${rc} -eq 0 && "$(row filelog-delivery events/s)" == "| filelog-delivery | events/s | 0 | 71000 | – |"* ]]; then
  pass "a zero base has no percentage"
else
  fail "a zero base has no percentage" "rc=${rc} out=${out}"
fi

# --- conformance: every table line has the header's seven columns ---
compare "${work}/fail-base.jsonl" "${work}/fail-new.jsonl" "main" "this run"
bad=$(grep '^|' <<<"${out}" | awk -F'|' 'NF != 9' | head -1)
if [[ ${rc} -eq 0 && -z "${bad}" && "${out}" == *"| main | this run |"* ]]; then
  pass "every table line has seven columns"
else
  fail "every table line has seven columns" "bad=${bad} out=${out}"
fi
# --- seam: the real script's results line is accepted ---
cat >"${work}/real.jsonl" <<'EOF'
{"input":"otlp","scenario":"outage","verdict":"pass","reason":"the server received exactly 200000 events","events_expected":200000,"events":200000,"requests":120,"failures":12,"bytes_raw":41943040,"bytes_compressed":4194304,"seconds":17.345,"events_per_s":11530,"mb_per_s":2.31,"collector_cpu_ms":9230,"collector_peak_rss_kb":183456,"contrib_repo":"https://github.com/open-telemetry/opentelemetry-collector-contrib.git","contrib_ref":"main","contrib_sha":"abc","dataset_go_sha":"def"}
EOF
compare "${work}/real.jsonl" "${work}/real.jsonl"
if [[ ${rc} -eq 0 && "$(row otlp-outage "collector peak RSS MB")" == "| otlp-outage | collector peak RSS MB | 179 | 179 | 0% | – | 1 / 1 |" &&
  "$(row otlp-outage "compressed MB")" == "| otlp-outage | compressed MB | 4 | 4 | 0% | – | 1 / 1 |" ]]; then
  pass "a results line as run-collector-e2e.sh writes it is compared"
else
  fail "a results line as run-collector-e2e.sh writes it is compared" "rc=${rc} out=${out}"
fi

# --- sad: wrong arguments and files that are not results fail with a reason ---
: >"${work}/empty.jsonl"
echo 'not json' >"${work}/garbage.jsonl"
echo '{"input":"otlp"}' >"${work}/partial.jsonl"
for case in \
  "|usage:" \
  "${work}/base.jsonl|usage:" \
  "${work}/base.jsonl ${work}/new.jsonl main|usage:" \
  "${work}/missing.jsonl ${work}/new.jsonl|missing.jsonl is missing or empty" \
  "${work}/base.jsonl ${work}/empty.jsonl|empty.jsonl is missing or empty" \
  "${work}/garbage.jsonl ${work}/new.jsonl|garbage.jsonl is not run-collector-e2e.sh results" \
  "${work}/base.jsonl ${work}/partial.jsonl|partial.jsonl is not run-collector-e2e.sh results"; do
  args="${case%%|*}" want="${case#*|}"
  read -r -a argv <<<"${args}"
  compare ${argv[@]+"${argv[@]}"}
  if [[ ${rc} -ne 0 && "${out}" == *"${want}"* ]]; then
    pass "'${args##*/}' fails with '${want}'"
  else
    fail "'${args##*/}' fails with '${want}'" "rc=${rc} out=${out}"
  fi
done

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
