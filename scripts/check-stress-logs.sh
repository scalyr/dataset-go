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
# Fails unless a stress run (scripts/run-stress-test.sh in CI) really happened
# and lost nothing. examples/stress exits 0 even when events are dropped or
# broken, so this is the gate for that, and for a run that executed nothing.
#
# Usage: scripts/check-stress-logs.sh [DIR] [EVENTS]
#   DIR    - where the logs are (default examples/stress)
#   EVENTS - events per scenario (default 10000)
#
# Expects the two scenarios CI runs: out-EVENTS-EVENTS.log and out-EVENTS--1.log
# (the console logs) and one log-*.log (TSV) per scenario. Checks that the LAST
# `Transfer Stats` line of each console log has successRate 1 (it is logged every
# 15 s, so an early line proves nothing), and that the last row of each TSV has
# EvProcessed equal to EVENTS and EvBroken and EvDropped 0. Compatible with bash 3.2.

set -euo pipefail

DIR="${1-examples/stress}"
EVENTS="${2-10000}"
[[ $# -le 2 && "${EVENTS}" =~ ^[1-9][0-9]*$ ]] || {
  sed -n 's/^# \{0,1\}//; 20,22p' "$0" >&2
  exit 2
}
cd "${DIR}"

for f in "out-${EVENTS}-${EVENTS}.log" "out-${EVENTS}--1.log"; do
  last=$(grep 'Transfer Stats:' "${f}" | tail -n 1) || true
  [[ "${last}" == *'"successRate": 1,'* || "${last}" == *'"successRate": 1}'* ]] ||
    {
      echo "::error::last Transfer Stats in ${f} is not successRate 1: ${last:-none}"
      exit 1
    }
done

n=0
for f in log-*.log; do
  [[ -e "${f}" ]] || break
  n=$((n + 1))
  LC_ALL=C awk -F'\t' -v events="${EVENTS}" 'NR==1{for(i=1;i<=NF;i++)c[$i]=i;next}
    {p=$c["EvProcessed"];b=$c["EvBroken"];d=$c["EvDropped"]}
    END{exit !(NR>1 && p==events && b==0 && d==0)}' "${f}" ||
    {
      echo "::error::${f}: events lost or not all processed"
      exit 1
    }
done
[[ ${n} -eq 2 ]] || {
  echo "::error::expected 2 log-*.log, found ${n}"
  exit 1
}
echo "stress logs OK: ${EVENTS} events, 2 scenarios"
