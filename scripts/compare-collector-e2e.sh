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
# Compares the performance in two sets of scripts/run-collector-e2e.sh results
# and prints a markdown table: per input and scenario, the median of each metric
# over the passing runs, the change from BASE to NEW, the noise, and how many
# runs passed on each side (only those are counted).
#
# Usage: scripts/compare-collector-e2e.sh BASE.jsonl NEW.jsonl [BASE_LABEL NEW_LABEL]
#
# Each file holds the results.jsonl lines of one or more repeats. The noise of
# a metric is the larger of the two spreads, (max - min) / median, so a change
# within it is not told apart from chance. A change beyond it is named better or
# worse, but only with at least 5 passing runs on each side: with fewer, the
# spread underestimates the noise, and in an A/A test (the same build on both
# sides) a 20-row table names some change by chance in most runs at 3 runs per
# side, and in nearly all at 2. With fewer than two runs on a side there is no
# spread at all, and the noise is a dash.
#
# In A/A runs on GitHub's runners, the collector's CPU time in the delivery
# runs was the steadiest metric (a few percent), events/s moved more with the
# runner's other load (the otlp runs most), and peak RSS, which follows the Go
# GC, the most (up to ~40%). The outage scenario's time is mostly the outage
# itself, and its CPU time also varies widely. Each run's time and CPU
# include the collector's start, the same for both, which damps the relative
# change of a short run. compressed MB changes only with the payload.
# requests also moves by one with timing (where the buffers happen to be cut),
# and a count can have no spread on a side by chance (all five runs at 6), so
# a change of one request is never named.

set -euo pipefail

die() {
  echo "compare-collector-e2e: $*" >&2
  exit 1
}

[[ $# -eq 2 || $# -eq 4 ]] || die "usage: $0 BASE.jsonl NEW.jsonl [BASE_LABEL NEW_LABEL]"
base="$1" new="$2" base_label="${3:-base}" new_label="${4:-new}"
for f in "${base}" "${new}"; do
  [[ -s "${f}" ]] || die "${f} is missing or empty"
  jq -e -s 'all(.[]; type == "object" and has("input") and has("scenario") and has("verdict"))' "${f}" >/dev/null 2>&1 ||
    die "${f} is not run-collector-e2e.sh results (JSON lines with input, scenario and verdict)"
done

jq -n -r --slurpfile b "${base}" --slurpfile n "${new}" --arg bl "${base_label}" --arg nl "${new_label}" '
  def median: sort | if length == 0 then null
    elif length % 2 == 1 then .[length / 2 | floor]
    else (.[length / 2 - 1] + .[length / 2]) / 2 end;
  # (max - min) / median, in percent; 0 for fewer than two values.
  def spread: if length < 2 then 0 else (median) as $m
    | if $m == 0 then 0 else (max - min) / $m * 100 end end;
  def r1: . * 10 | round / 10;
  def fmt: if . == null then "–"
    elif . >= 100 then round | tostring
    else . * 100 | round / 100 | tostring end;
  def values($rows; $run; $k): [$rows[] | select(.verdict == "pass" and "\(.input)-\(.scenario)" == $run)
    | .[$k] | select(type == "number")];
  # key, label, scale, whether higher is better, the smallest change named
  # (in the unit of the key)
  [["events_per_s", "events/s", 1, true, 0],
   ["collector_cpu_ms", "collector CPU s", 0.001, false, 0],
   ["collector_peak_rss_kb", "collector peak RSS MB", (1 / 1024), false, 0],
   ["requests", "requests", 1, false, 2],
   ["bytes_compressed", "compressed MB", (1 / 1048576), false, 0]] as $metrics
  | ([$b[], $n[]] | map("\(.input)-\(.scenario)") | unique) as $runs
  | "| run | metric | \($bl) | \($nl) | change | noise | passing runs |",
    "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ($runs[] as $run
      | ([$b[] | select("\(.input)-\(.scenario)" == $run and .verdict == "pass")] | length) as $bc
      | ([$n[] | select("\(.input)-\(.scenario)" == $run and .verdict == "pass")] | length) as $nc
      | $metrics[] as [$k, $label, $scale, $higher, $least]
      | values($b; $run; $k) as $bv | values($n; $run; $k) as $nv
      | select(($bv | length) + ($nv | length) > 0)
      | ($bv | median) as $bm | ($nv | median) as $nm
      | (if ($bv | length) < 2 or ($nv | length) < 2 then null
         else [($bv | spread), ($nv | spread)] | max end) as $noise
      | (if $bm == null or $nm == null or $bm == 0 then null else ($nm - $bm) / $bm * 100 end) as $d
      | (if $d == null then "–"
         elif ($d | r1) == 0 then "0%"
         else (if $d > 0 then "+" else "" end) + ($d | r1 | tostring) + "%"
           + (if $noise == null or ($bv | length) < 5 or ($nv | length) < 5 or ($d | fabs) <= $noise
              or ($nm - $bm | fabs) < $least then ""
              elif ($d > 0) == $higher then " better" else " worse" end) end) as $change
      | "| \($run) | \($label) | \(if $bm == null then null else $bm * $scale end | fmt) | \(if $nm == null then null else $nm * $scale end | fmt) | \($change) | \(if $noise == null then "–" else "\($noise | r1)%" end) | \($bc) / \($nc) |"),
    # A run that never passed has no row above, so name every failure here.
    ([[$bl, $b], [$nl, $n]][] as [$label, $rows] | $runs[] as $run
      | [$rows[] | select("\(.input)-\(.scenario)" == $run)] as $all
      | ($all | map(select(.verdict != "pass")) | length) as $failed
      | select($failed > 0)
      | "\n\($run): \($failed) of \($all | length) runs failed in \($label) and are not counted.")
'
