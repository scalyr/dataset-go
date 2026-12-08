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
# Helpers of the nightly fuzz workflow (.github/workflows/fuzz.yaml).
#
#   fuzz-ci.sh matrix
#       Reads "Target package" lines (the output of `make fuzz-targets`) on stdin and
#       prints a GitHub Actions matrix, {"include":[{"target":"FuzzX"},...]}, so a new
#       Fuzz function reaches the workflow without anyone editing it. Fails on empty input.
#
#   fuzz-ci.sh crashers TARGET OUTDIR
#       Run it from the repo root after `make fuzz FUZZ=TARGET` failed. Copies the inputs
#       that the fuzzer wrote to pkg/*/testdata/fuzz/TARGET/ and git does not track into
#       OUTDIR (keeping their paths) and prints a Markdown report with the inputs and the
#       command that reproduces them. Prints nothing and copies nothing when there are none.

set -euo pipefail

die() {
  echo "fuzz-ci: $*" >&2
  exit 2
}

matrix() {
  local out
  out=$(awk 'NF { if (NF != 2 || $1 !~ /^Fuzz[A-Za-z0-9_]*$/) { bad = 1; exit } printf "%s{\"target\":\"%s\"}", n++ ? "," : "", $1 } END { if (bad || !n) exit 1; print "" }')    || die "matrix: expected one or more 'Target package' lines on stdin"
  printf '{"include":[%s]}\n' "${out}"
}

crashers() {
  local target="${1:-}" outdir="${2:-}"
  [[ "${target}" =~ ^Fuzz[A-Za-z0-9_]*$ ]] || die "crashers: '${target}' is not a Fuzz target name"
  [[ -n "${outdir}" ]] || die "crashers: missing OUTDIR"
  local files=() f
  while IFS= read -r -d '' f; do
    files+=("${f}")
  done < <(git ls-files --others --exclude-standard -z -- "pkg/*/testdata/fuzz/${target}/*")
  [[ ${#files[@]} -gt 0 ]] || return 0
  for f in "${files[@]}"; do
    mkdir -p "${outdir}/$(dirname "${f}")"
    cp "${f}" "${outdir}/${f}"
  done
  echo "### ${target} found ${#files[@]} crashing input(s)"
  echo
  for f in "${files[@]}"; do
    echo "#### \`${f}\`"
    echo
    echo '~~~~~~'
    # A crasher can be megabytes, the artifact has the whole file.
    head -c 4096 "${f}"
    [[ $(wc -c <"${f}") -le 4096 ]] || printf '\n... truncated, see the artifact'
    echo
    echo '~~~~~~'
    echo
  done
  echo "Reproduce locally after downloading the artifact into the repo root:"
  echo
  echo '```'
  echo "go test -race ./${files[0]%/testdata/fuzz/*} -run '^${target}\$'"
  echo '```'
  echo
  echo "Fix the bug, then commit the file(s) above as corpus seeds (AGENTS.md -> Tests)."
}

case "${1:-}" in
  matrix) matrix ;;
  crashers) shift; crashers "$@" ;;
  *) die "usage: fuzz-ci.sh matrix | crashers TARGET OUTDIR" ;;
esac
