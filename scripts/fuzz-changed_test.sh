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
# Tests for scripts/fuzz-changed.sh. Runs offline: a scratch git history and a
# fake `gh` first on PATH, whose answer each case sets through FAKE_GH_*.
#
# Usage: scripts/fuzz-changed_test.sh

set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
script="${here}/fuzz-changed.sh"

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

# fake gh: prints FAKE_GH_SHA (possibly empty) or fails with FAKE_GH_FAIL=1, and
# records the API path it was asked for.
mkdir -p "${scratch}/bin"
cat >"${scratch}/bin/gh" <<'EOF'
#!/usr/bin/env bash
echo "$*" >>"${FAKE_GH_LOG}"
[[ "${FAKE_GH_FAIL:-}" == 1 ]] && { echo "HTTP 502" >&2; exit 1; }
printf '%s' "${FAKE_GH_SHA:-}"
EOF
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
    # a subshell ($(commit ...)) cannot bump a counter, so number by the commits so far
    echo "${msg} $(git rev-list --all --count 2>/dev/null)" >"${f}"
  done
  git add -A
  git commit -q -m "${msg}"
  git rev-parse HEAD
}

base=$(commit base pkg/a/a.go go.mod README.md Makefile)
docs=$(commit docs README.md AGENTS.md TESTING.md docs/ARCHITECTURE.md .github/workflows/unit-tests.yaml scripts/bench-compare.sh examples/client/main.go)
code=$(commit code pkg/a/a.go)
corpus=$(commit corpus pkg/a/testdata/fuzz/FuzzX/seed1)
internal=$(commit internal internal/eventgen/g.go)
gomod=$(commit gomod go.sum)
mk=$(commit makefile Makefile)
fz=$(commit fuzzscript scripts/fuzz-ci.sh)
wf=$(commit workflow .github/workflows/fuzz.yaml)

# run_case EVENT SHA_OR_- CHECKOUT_COMMIT : sets out and rc
run_case() {
  git checkout -q "$3"
  out=$(EVENT_NAME="$1" GITHUB_REPOSITORY=o/r FAKE_GH_SHA="$2" PATH="${scratch}/bin:${PATH}" "${script}" 2>&1)
  rc=$?
}

# expect NAME WANT_CHANGED
expect() {
  if [[ ${rc} -eq 0 && "${out}" == "changed=$2"$'\n'reason=* ]]; then
    pass "$1"
  else
    fail "$1" "rc=${rc} out=[${out}]"
  fi
}

run_case schedule "" "${docs}"
expect "no previous run: fuzz" true
run_case schedule "${docs}" "${docs}"
expect "same commit as the last run: skip" false
run_case schedule "${base}" "${docs}"
expect "only docs, other workflows, other scripts and examples changed: skip" false
run_case schedule "${base}" "${code}"
expect "pkg code changed: fuzz" true
run_case schedule "${code}" "${corpus}"
expect "corpus seed added: fuzz" true
run_case schedule "${corpus}" "${internal}"
expect "internal changed: fuzz" true
run_case schedule "${internal}" "${gomod}"
expect "go.sum changed: fuzz" true
run_case schedule "${gomod}" "${mk}"
expect "Makefile changed: fuzz" true
run_case schedule "${mk}" "${fz}"
expect "a fuzz script changed: fuzz" true
run_case schedule "${fz}" "${wf}"
expect "the fuzz workflow changed: fuzz" true
run_case schedule "${wf}" "${wf}"
expect "unchanged again after a fuzzed commit: skip" false

# fail open
run_case schedule "0123456789abcdef0123456789abcdef01234567" "${docs}"
expect "baseline commit missing from the checkout: fuzz" true
run_case schedule "not-a-sha" "${docs}"
expect "baseline that is not a SHA: fuzz" true
git checkout -q "${docs}"
out=$(EVENT_NAME=schedule GITHUB_REPOSITORY=o/r FAKE_GH_FAIL=1 PATH="${scratch}/bin:${PATH}" "${script}" 2>"${scratch}/stderr")
rc=$?
expect "API error: fuzz" true
# the error stays in the log (stderr), not in the $GITHUB_OUTPUT lines
if grep -q "HTTP 502" "${scratch}/stderr"; then pass "API error: gh's message is kept on stderr"; else fail "API error: gh's message is kept on stderr" "$(cat "${scratch}/stderr")"; fi
out=$(EVENT_NAME=schedule FAKE_GH_SHA="${docs}" PATH="${scratch}/bin:${PATH}" "${script}" 2>&1)
rc=$?
expect "no repository given: fuzz" true

# manual runs always fuzz and never ask the API
: >"${FAKE_GH_LOG}"
run_case workflow_dispatch "${docs}" "${docs}"
expect "manual run on an unchanged commit: fuzz" true
if [[ ! -s "${FAKE_GH_LOG}" ]]; then pass "manual run does not call the API"; else fail "manual run does not call the API" "$(cat "${FAKE_GH_LOG}")"; fi
run_case "" "${docs}" "${docs}"
expect "unknown event: fuzz" true

# seam: the API request asks for the last successful scheduled run on main
: >"${FAKE_GH_LOG}"
run_case schedule "${docs}" "${docs}"
if grep -q 'repos/o/r/actions/workflows/fuzz.yaml/runs?branch=main&event=schedule&status=success&per_page=1' "${FAKE_GH_LOG}"; then
  pass "request: last successful scheduled run of fuzz.yaml on main"
else
  fail "request: last successful scheduled run of fuzz.yaml on main" "$(cat "${FAKE_GH_LOG}")"
fi

# conformance: output is exactly two lines, valid for $GITHUB_OUTPUT
run_case schedule "${base}" "${code}"
if [[ $(wc -l <<<"${out}" | tr -d ' ') -eq 2 && "$(sed -n 1p <<<"${out}")" =~ ^changed=(true|false)$ && "$(sed -n 2p <<<"${out}")" == reason=* ]]; then
  pass "output: two lines, changed= and reason="
else
  fail "output: two lines, changed= and reason=" "${out}"
fi

# conformance: only the job that reads the run history gets actions: read
wf_file="${here}/../.github/workflows/fuzz.yaml"
if [[ $(grep -cE '^ +actions: read$' "${wf_file}") -eq 1 ]]; then
  pass "workflow: actions: read is granted once, to the versions job"
else
  fail "workflow: actions: read is granted once, to the versions job"
fi

# conformance: the workflow filters on the script's changed output
if grep -q "needs.versions.outputs.changed == 'true'" "${wf_file}"; then
  pass "workflow: the fuzz job is gated on changed"
else
  fail "workflow: the fuzz job is gated on changed"
fi

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
