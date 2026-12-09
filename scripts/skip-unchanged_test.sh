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
# Tests for scripts/skip-unchanged.sh and for how the unit and stress workflows
# use it. Runs offline: a scratch git history and a fake `gh` first on PATH,
# whose answers each case sets through FAKE_GH_*.
#
# Usage: scripts/skip-unchanged_test.sh

set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
script="${here}/skip-unchanged.sh"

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

scratch=$(mktemp -d)
trap 'rm -rf "${scratch}"' EXIT

# fake gh. The runs call prints "<sha> <id>" (FAKE_GH_RUN, may be empty); the
# artifacts call prints FAKE_GH_ARTIFACTS, one name per line. FAKE_GH_FAIL=runs
# or =artifacts makes that call fail. Every call is logged.
mkdir -p "${scratch}/bin"
cat >"${scratch}/bin/gh" <<'GH'
#!/usr/bin/env bash
echo "$*" >>"${FAKE_GH_LOG}"
case "$*" in
  *"/artifacts"*)
    [[ "${FAKE_GH_FAIL:-}" == artifacts ]] && { echo "HTTP 403" >&2; exit 1; }
    printf '%s' "${FAKE_GH_ARTIFACTS:-}"
    ;;
  *)
    [[ "${FAKE_GH_FAIL:-}" == runs ]] && { echo "HTTP 502" >&2; exit 1; }
    printf '%s' "${FAKE_GH_RUN:-}"
    ;;
esac
GH
chmod +x "${scratch}/bin/gh"
export FAKE_GH_LOG="${scratch}/gh.log"

repo="${scratch}/repo"
mkdir -p "${repo}"
cd "${repo}" || exit 1
git init -q
git config user.name t
git config user.email t@example.com

# commit MSG FILE... : touches the files with new content and commits them
commit() {
  local msg="$1"
  shift
  local f
  for f in "$@"; do
    mkdir -p "$(dirname "${f}")"
    echo "${msg} $(git rev-list --all --count 2>/dev/null)" >"${f}"
  done
  git add -A
  git commit -q -m "${msg}"
  git rev-parse HEAD
}

base=$(commit base pkg/a/a.go go.mod README.md Makefile)
docs=$(commit docs README.md AGENTS.md TESTING.md docs/ARCHITECTURE.md .github/workflows/fuzz.yaml scripts/bench-compare.sh)
code=$(commit code pkg/a/a.go)
example=$(commit example examples/stress/main.go)
wf=$(commit workflow .github/workflows/unit-tests.yaml)
corpus=$(commit corpus pkg/a/testdata/fuzz/FuzzX/seed1)
internal=$(commit internal internal/eventgen/g.go)
gomod=$(commit gomod go.sum)
mk=$(commit makefile Makefile)
fz=$(commit fuzzscript scripts/fuzz-ci.sh)
decider=$(commit decider scripts/skip-unchanged.sh)
fzwf=$(commit fuzzworkflow .github/workflows/fuzz.yaml)

# call_paths WORKFLOW : the arguments of its skip-unchanged.sh call after the
# workflow file name, one per line, quotes removed (the call may span lines)
call_paths() {
  awk '/skip-unchanged.sh [a-z-]+\.yaml/ {f=1}
    f {print; if ($0 !~ /\\$/) exit}' "$1" |
    sed -e 's/|.*$//' -e 's/\\$//' -e "s/'//g" -e 's/^.*skip-unchanged.sh [a-z-]*\.yaml//' | tr -s ' ' '\n' | sed '/^$/d'
}

paths=(pkg internal examples test go.mod go.sum Makefile tools scripts/go-versions.sh .github/workflows/unit-tests.yaml)
matrix='["1.24","1.25"]'
art="go-matrix-1.24_1.25"

# run_case EVENT RUN ARTIFACTS CHECKOUT [MATRIX] : sets out and rc
run_case() {
  git checkout -q "$4"
  : >"${FAKE_GH_LOG}"
  out=$(EVENT_NAME="$1" GITHUB_REPOSITORY=o/r FAKE_GH_RUN="$2" FAKE_GH_ARTIFACTS="$3" MATRIX="${5-${matrix}}" \
    PATH="${scratch}/bin:${PATH}" "${script}" "unit-tests.yaml" "${paths[@]}" 2>&1)
  rc=$?
}

# expect NAME WANT_CHANGED [REASON_PATTERN]
expect() {
  if [[ ${rc} -eq 0 && "${out}" == "changed=$2"$'\n'reason=* && "${out}" == *"${3:-}"* ]]; then
    pass "$1"
  else
    fail "$1" "rc=${rc} out=[${out}]"
  fi
}

# happy path: skip
run_case schedule "${docs} 11" "${art}" "${docs}"
expect "same commit, same matrix: skip" false
run_case schedule "${base} 11" "${art}"$'\n'"logs-x" "${docs}"
expect "only docs, other workflows and other scripts changed: skip" false "Go matrix is still 1.24_1.25"

# changed paths: run
run_case schedule "${base} 11" "${art}" "${code}"
expect "pkg changed: run" true "pkg/a/a.go"
run_case schedule "${code} 11" "${art}" "${example}"
expect "examples changed: run" true "examples/stress/main.go"
run_case schedule "${example} 11" "${art}" "${wf}"
expect "the workflow file itself changed: run" true
run_case schedule "${wf} 11" "${art}" "${wf}"
expect "unchanged again after a run: skip" false

# matrix
run_case schedule "${docs} 11" "go-matrix-1.24_1.25_1.26" "${docs}"
expect "Go matrix changed, no code change: run" true "matrix changed"
run_case schedule "${docs} 11" "logs-x" "${docs}"
expect "baseline recorded no matrix (bootstrap): run" true "recorded no Go matrix"
run_case schedule "${docs} 11" "" "${docs}"
expect "baseline has no artifacts at all: run" true "recorded no Go matrix"
run_case schedule "${docs} 11" "${art}" "${docs}" 'not json'
expect "matrix unreadable: run" true "not a list of versions"
run_case schedule "${docs} 11" "${art}" "${docs}" '[]'
expect "empty matrix: run" true "not a list of versions"
run_case schedule "${docs} 11" "${art}" "${docs}" '["1.24",1.25]'
expect "matrix with a non-string: run" true
run_case schedule "${docs} 11" "${art}" "${docs}" '["a/b"]'
expect "matrix that is no valid artifact name: run" true
run_case schedule "${docs} 11" "${art}" "${docs}" '["1.25"]'
expect "single-version matrix, different from the baseline: run" true
run_case schedule "${docs} 11" "go-matrix-1.25" "${docs}" '["1.25"]'
expect "single-version matrix, same as the baseline: skip" false

# the fuzz workflow: its own path list (parsed from fuzz.yaml, so this follows the
# call), the corpus under pkg/ counts, no MATRIX
fuzz_paths=()
while IFS= read -r p; do fuzz_paths+=("${p}"); done < <(call_paths "${here}/../.github/workflows/fuzz.yaml")
run_fuzz() { # BASE_SHA CHECKOUT
  local saved=("${paths[@]}")
  paths=("${fuzz_paths[@]}")
  run_case schedule "$1 11" "" "$2" ""
  paths=("${saved[@]}")
}
if [[ ${#fuzz_paths[@]} -ge 7 ]]; then pass "fuzz.yaml: the path list was read from the workflow"; else fail "fuzz.yaml: the path list was read from the workflow" "${fuzz_paths[*]}"; fi
run_fuzz "${docs}" "${docs}"
expect "fuzz: same commit as the last run: skip" false
run_fuzz "${code}" "${wf}"
expect "fuzz: only examples and another workflow changed: skip" false
run_fuzz "${wf}" "${corpus}"
expect "fuzz: a corpus seed added under pkg/*/testdata/fuzz: run" true "pkg/a/testdata/fuzz/FuzzX/seed1"
run_fuzz "${corpus}" "${internal}"
expect "fuzz: internal changed: run" true
run_fuzz "${internal}" "${gomod}"
expect "fuzz: go.sum changed: run" true
run_fuzz "${gomod}" "${mk}"
expect "fuzz: Makefile changed: run" true
run_fuzz "${mk}" "${fz}"
expect "fuzz: a fuzz script changed: run" true
run_fuzz "${fz}" "${decider}"
expect "fuzz: the decision script changed: run" true
run_fuzz "${decider}" "${fzwf}"
expect "fuzz: the fuzz workflow changed: run" true
run_fuzz "${base}" "${docs}"
expect "fuzz: the fuzz workflow edited in a docs commit still counts: run" true
run_fuzz "${fzwf}" "${fzwf}"
expect "fuzz: unchanged again after a run: skip" false
if [[ $(wc -l <<<"${out}" | tr -d ' ') -eq 2 ]]; then pass "fuzz: no MATRIX gives two output lines"; else fail "fuzz: no MATRIX gives two output lines" "${out}"; fi

# The path lists the workflows really pass. The cases above use fixed lists; these
# read each workflow's call, so dropping a path from a workflow fails a case.
# required_case WORKFLOW MATRIX_OR_EMPTY SKIP_EXTRA_FILES... -- PATH|SAMPLE...
# For every required PATH, a commit touching SAMPLE (a file under it) must make
# the run go ahead; a commit touching only docs, other workflows and other
# scripts (and SKIP_EXTRA_FILES) must not.
tip=${fzwf}
required_case() {
  local file="$1" mx="$2" extra=() e p sample before after
  shift 2
  while [[ "$1" != "--" ]]; do extra+=("$1"); shift; done
  shift
  local saved=("${paths[@]}")
  paths=()
  while IFS= read -r p; do paths+=("${p}"); done < <(call_paths "${here}/../.github/workflows/${file}")
  local artifacts=""
  [[ -n "${mx}" ]] && artifacts="go-matrix-$(jq -r 'join("_")' <<<"${mx}")"
  for e in "$@"; do
    p="${e%%|*}"
    sample="${e##*|}"
    git checkout -q "${tip}"
    before=${tip}
    after=$(commit "touch ${p}" "${sample}")
    tip=${after}
    run_case schedule "${before} 11" "${artifacts}" "${after}" "${mx}"
    expect "${file}: a change to ${p} (${sample}): run" true
  done
  git checkout -q "${tip}"
  before=${tip}
  after=$(commit "docs only" README.md docs/ARCHITECTURE.md AGENTS.md scripts/bench-compare.sh .github/workflows/benchmarks.yaml ${extra[@]+"${extra[@]}"})
  tip=${after}
  run_case schedule "${before} 11" "${artifacts}" "${after}" "${mx}"
  expect "${file}: only docs, other workflows and other scripts${extra[0]:+ and ${extra[*]}} changed: skip" false
  paths=("${saved[@]}")
}

required_case unit-tests.yaml "${matrix}" -- \
  "pkg|pkg/a/zz.go" "internal|internal/zz/z.go" "examples|examples/client/zz.go" "test|test/testdata/zz.json" \
  "tools|tools/zz.go" "go.mod|go.mod" "go.sum|go.sum" "Makefile|Makefile" \
  "scripts/go-versions.sh|scripts/go-versions.sh" "scripts/skip-unchanged.sh|scripts/skip-unchanged.sh" \
  ".github/workflows/unit-tests.yaml|.github/workflows/unit-tests.yaml"
required_case stress-tests.yaml "${matrix}" -- \
  "pkg|pkg/a/zz.go" "internal|internal/zz/z.go" "examples|examples/stress/zz.go" "go.mod|go.mod" "go.sum|go.sum" \
  "scripts/run-stress-test.sh|scripts/run-stress-test.sh" "scripts/go-versions.sh|scripts/go-versions.sh" \
  "scripts/skip-unchanged.sh|scripts/skip-unchanged.sh" ".github/workflows/stress-tests.yaml|.github/workflows/stress-tests.yaml"
# fuzz: no matrix; the corpus and the fuzz scripts count, examples, test/, tools/, other scripts and workflows do not
required_case fuzz.yaml "" examples/client/main.go test/testdata/zz.json tools/zz.go .github/workflows/unit-tests.yaml scripts/run-stress-test.sh -- \
  "pkg|pkg/a/testdata/fuzz/FuzzX/zz" "internal|internal/zz/z.go" "go.mod|go.mod" "go.sum|go.sum" "Makefile|Makefile" \
  "scripts/fuzz*|scripts/fuzz-zz.sh" "scripts/skip-unchanged.sh|scripts/skip-unchanged.sh" ".github/workflows/fuzz.yaml|.github/workflows/fuzz.yaml"

# fail open
run_case schedule "" "${art}" "${docs}"
expect "no previous run: run" true "no earlier successful"
run_case schedule "0123456789abcdef0123456789abcdef01234567 11" "${art}" "${docs}"
expect "baseline commit missing from the checkout: run" true "not in this checkout"
run_case schedule "not-a-sha 11" "${art}" "${docs}"
expect "baseline that is not a SHA: run" true
run_case schedule "${docs}" "${art}" "${docs}"
expect "no run id: run" true "no run id"
for failing in runs artifacts; do
  git checkout -q "${docs}"
  out=$(EVENT_NAME=schedule GITHUB_REPOSITORY=o/r FAKE_GH_FAIL=${failing} FAKE_GH_RUN="${docs} 11" FAKE_GH_ARTIFACTS="${art}" MATRIX="${matrix}" \
    PATH="${scratch}/bin:${PATH}" "${script}" unit-tests.yaml "${paths[@]}" 2>"${scratch}/stderr")
  rc=$?
  expect "API error on ${failing}: run" true
  if grep -q "HTTP" "${scratch}/stderr"; then pass "API error on ${failing}: gh's message is kept on stderr"; else fail "API error on ${failing}: gh's message is kept on stderr" "$(cat "${scratch}/stderr")"; fi
done
out=$(EVENT_NAME=schedule FAKE_GH_RUN="${docs} 11" MATRIX="${matrix}" PATH="${scratch}/bin:${PATH}" "${script}" unit-tests.yaml "${paths[@]}" 2>&1)
rc=$?
expect "no repository given: run" true

# other events always run and never ask the API
for ev in workflow_dispatch pull_request push merge_group ""; do
  run_case "${ev}" "${docs} 11" "${art}" "${docs}"
  expect "event '${ev}' on an unchanged commit: run" true
  if [[ ! -s "${FAKE_GH_LOG}" ]]; then pass "event '${ev}' does not call the API"; else fail "event '${ev}' does not call the API" "$(cat "${FAKE_GH_LOG}")"; fi
  if [[ "${out}" == *$'\n'"matrix_key=1.24_1.25" ]]; then pass "event '${ev}' still reports the matrix key"; else fail "event '${ev}' still reports the matrix key" "${out}"; fi
done

# without MATRIX: no matrix lookup, two output lines (the fuzz workflow)
git checkout -q "${docs}"
: >"${FAKE_GH_LOG}"
out=$(EVENT_NAME=schedule GITHUB_REPOSITORY=o/r FAKE_GH_RUN="${base} 11" PATH="${scratch}/bin:${PATH}" "${script}" unit-tests.yaml "${paths[@]}" 2>&1)
rc=$?
expect "no MATRIX, only docs changed: skip" false
if [[ $(wc -l <<<"${out}" | tr -d ' ') -eq 2 ]] && ! grep -q artifacts "${FAKE_GH_LOG}"; then pass "no MATRIX: two lines, no artifact call"; else fail "no MATRIX: two lines, no artifact call" "${out}"; fi

# usage
if "${script}" unit-tests.yaml >/dev/null 2>&1; then fail "no paths given is a usage error"; else pass "no paths given is a usage error"; fi

# seams: the requests
run_case schedule "${docs} 77" "${art}" "${docs}"
if grep -q '^api repos/o/r/actions/workflows/unit-tests.yaml/runs?branch=main&event=schedule&status=success&per_page=1' "${FAKE_GH_LOG}" &&
  grep -q '^api repos/o/r/actions/runs/77/artifacts' "${FAKE_GH_LOG}"; then
  pass "requests: last successful scheduled run, then that run's artifacts"
else
  fail "requests: last successful scheduled run, then that run's artifacts" "$(cat "${FAKE_GH_LOG}")"
fi

# conformance: output is changed=, reason=, matrix_key= and nothing else
run_case schedule "${base} 11" "${art}" "${code}"
if [[ $(wc -l <<<"${out}" | tr -d ' ') -eq 3 && "$(sed -n 1p <<<"${out}")" =~ ^changed=(true|false)$ &&
  "$(sed -n 2p <<<"${out}")" == reason=* && "$(sed -n 3p <<<"${out}")" == matrix_key=* ]]; then
  pass "output: changed=, reason=, matrix_key="
else
  fail "output: changed=, reason=, matrix_key=" "${out}"
fi

# conformance: the workflows
for pair in "unit-tests.yaml:build" "stress-tests.yaml:stress-tests"; do
  file="${pair%%:*}"
  job="${pair##*:}"
  wf_file="${here}/../.github/workflows/${file}"
  if [[ $(grep -cE '^ +actions: read$' "${wf_file}") -eq 1 ]]; then
    pass "${file}: actions: read is granted once, to the versions job"
  else
    fail "${file}: actions: read is granted once, to the versions job"
  fi
  if grep -q "skip-unchanged.sh ${file}" "${wf_file}" && grep -q "\.github/workflows/${file}" "${wf_file}"; then
    pass "${file}: the decision lists its own workflow file as relevant"
  else
    fail "${file}: the decision lists its own workflow file as relevant"
  fi
  # the heavy job is skipped on changed == 'false' only, so an empty output runs it
  if awk -v job="  ${job}:" '$0 == job {f=1; next} f && /^  [a-z]/ {f=0} f' "${wf_file}" | grep -q "needs.versions.outputs.changed != 'false'"; then
    pass "${file}: the ${job} job is skipped only on changed == 'false'"
  else
    fail "${file}: the ${job} job is skipped only on changed == 'false'"
  fi
  if awk '/^  result:/ {f=1; next} f' "${wf_file}" | grep -q "CHANGED.*== false"; then
    pass "${file}: the result job accepts a skipped job when nothing changed"
  else
    fail "${file}: the result job accepts a skipped job when nothing changed"
  fi
  # shellcheck disable=SC2016  # the pattern is literal YAML, not a shell expansion
  if grep -q 'name: go-matrix-${{ steps.changes.outputs.matrix_key }}' "${wf_file}" && grep -q "github.event_name == 'schedule'" "${wf_file}"; then
    pass "${file}: scheduled runs record the matrix as an artifact"
  else
    fail "${file}: scheduled runs record the matrix as an artifact"
  fi
  # the decision step, the record step and the upload step are all best effort
  if [[ $(grep -c 'continue-on-error: true' "${wf_file}") -eq 3 ]]; then
    pass "${file}: the decision, record and upload steps fail open"
  else
    fail "${file}: the decision, record and upload steps fail open"
  fi
  if grep -q 'overwrite: true' "${wf_file}"; then
    pass "${file}: the matrix upload overwrites, so a re-run of the job does not fail"
  else
    fail "${file}: the matrix upload overwrites, so a re-run of the job does not fail"
  fi
done

# conformance: fuzz.yaml gates the fuzz job on changed and grants actions: read once
fz_file="${here}/../.github/workflows/fuzz.yaml"
if grep -q "needs.versions.outputs.changed == 'true'" "${fz_file}"; then pass "fuzz.yaml: the fuzz job is gated on changed"; else fail "fuzz.yaml: the fuzz job is gated on changed"; fi
if [[ $(grep -cE '^ +actions: read$' "${fz_file}") -eq 1 ]]; then pass "fuzz.yaml: actions: read is granted once, to the versions job"; else fail "fuzz.yaml: actions: read is granted once, to the versions job"; fi
if ! grep -q "MATRIX:" "${fz_file}"; then pass "fuzz.yaml: passes no MATRIX (the Go version does not count)"; else fail "fuzz.yaml: passes no MATRIX"; fi

# conformance: every path a workflow gives the script is real (exists, or a glob that matches),
# and each workflow lists itself and the decision script
root="${here}/.."
for file in unit-tests.yaml stress-tests.yaml fuzz.yaml; do
  given=()
  while IFS= read -r p; do given+=("${p}"); done < <(call_paths "${root}/.github/workflows/${file}")
  bad=""
  for g in "${given[@]}"; do
    # shellcheck disable=SC2086  # the glob is meant to expand
    if ! compgen -G "${root}/${g}" >/dev/null; then bad="${bad} ${g}"; fi
  done
  if [[ ${#given[@]} -gt 0 && -z "${bad}" ]]; then pass "${file}: every path given to skip-unchanged.sh exists"; else fail "${file}: every path given to skip-unchanged.sh exists" "missing:${bad}"; fi
  if printf '%s\n' "${given[@]}" | grep -qx ".github/workflows/${file}" && printf '%s\n' "${given[@]}" | grep -qx "scripts/skip-unchanged.sh"; then
    pass "${file}: lists itself and the decision script"
  else
    fail "${file}: lists itself and the decision script"
  fi
done

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
