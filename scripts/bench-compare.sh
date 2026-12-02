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
# Runs the Go benchmarks on BASE and on the working tree, and prints a
# benchstat comparison. BASE is checked out in a temporary worktree, which is
# removed on every exit path, so the working tree is left as it was.
#
# Usage: scripts/bench-compare.sh [BASE]          (BASE defaults to main)
#
# Environment:
#   BENCH        -bench regexp (default: .)
#   BENCH_COUNT  -count per side (default: 6; benchstat needs >= 6 for a p-value)
#   BENCH_TIME   -benchtime (default: go test's default)
#   BENCH_OUT    directory to copy base.txt, head.txt and benchstat.txt into

set -euo pipefail

base="${1:-main}"
bench="${BENCH:-.}"
count="${BENCH_COUNT:-6}"

if ! [[ "${count}" =~ ^[1-9][0-9]*$ ]]; then
  echo "BENCH_COUNT must be a positive integer, got: ${count}" >&2
  exit 2
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
if ! base_sha=$(git -C "${root}" rev-parse --verify --quiet "${base}^{commit}"); then
  echo "unknown BASE: ${base}" >&2
  exit 2
fi

work=$(mktemp -d)
worktree="${work}/base"
cleanup() {
  if [[ -d "${worktree}" ]]; then
    git -C "${root}" worktree remove --force "${worktree}" >/dev/null 2>&1 || true
  fi
  git -C "${root}" worktree prune
  rm -rf "${work}"
}
# bash runs the EXIT trap on a fatal signal too (Ctrl-C, kill), not only on exit.
trap cleanup EXIT

git -C "${root}" worktree add --quiet --detach "${worktree}" "${base_sha}"

# run_bench DIR OUT : runs the benchmarks of the module in DIR into OUT.
run_bench() {
  (
    cd "$1"
    go test -run '^$' -bench "${bench}" -benchmem -count="${count}" \
      ${BENCH_TIME:+-benchtime="${BENCH_TIME}"} ./...
  ) >"$2"
}

echo "Running benchmarks on ${base} (${base_sha:0:12})" >&2
run_bench "${worktree}" "${work}/base.txt"
echo "Running benchmarks on the working tree" >&2
run_bench "${root}" "${work}/head.txt"

benchstat() { "${root}/scripts/go-tool.sh" benchstat "$@"; }
if grep -q '^Benchmark' "${work}/base.txt"; then
  (cd "${work}" && benchstat base=base.txt head=head.txt) >"${work}/benchstat.txt"
else
  echo "${base} has no benchmarks; showing the working tree only" >&2
  (cd "${work}" && benchstat head=head.txt) >"${work}/benchstat.txt"
fi
cat "${work}/benchstat.txt"

if [[ -n "${BENCH_OUT:-}" ]]; then
  mkdir -p "${BENCH_OUT}"
  cp "${work}/base.txt" "${work}/head.txt" "${work}/benchstat.txt" "${BENCH_OUT}/"
fi
