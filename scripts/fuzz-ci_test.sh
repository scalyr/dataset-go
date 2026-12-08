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
# Tests for scripts/fuzz-ci.sh. Runs offline in a scratch git repository and never
# starts a fuzzer. The matrix is also checked against the real `make fuzz-targets`
# (seam with the Makefile) and against the shape GitHub Actions accepts (conformance).
#
# Usage: scripts/fuzz-ci_test.sh

set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "${here}")"
script="${here}/fuzz-ci.sh"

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

# expect_eq NAME WANT GOT
expect_eq() {
  if [[ "$2" == "$3" ]]; then pass "$1"; else fail "$1" "want [$2] got [$3]"; fi
}

# expect_has NAME HAYSTACK NEEDLE
expect_has() {
  if [[ "$2" == *"$3"* ]]; then pass "$1"; else fail "$1" "missing [$3] in [$2]"; fi
}

scratch=$(mktemp -d)
trap 'rm -rf "${scratch}"' EXIT

# --- matrix ---------------------------------------------------------------

expect_eq "matrix: several targets" \
  '{"include":[{"target":"FuzzA"},{"target":"FuzzB"}]}' \
  "$(printf 'FuzzA ./pkg/a\nFuzzB ./pkg/b\n' | "${script}" matrix)"
expect_eq "matrix: single target" \
  '{"include":[{"target":"FuzzA"}]}' \
  "$(printf 'FuzzA ./pkg/a\n' | "${script}" matrix)"
expect_eq "matrix: blank lines are ignored" \
  '{"include":[{"target":"FuzzA"}]}' \
  "$(printf '\nFuzzA ./pkg/a\n\n' | "${script}" matrix)"

for bad in '' 'FuzzA' 'NotFuzz ./pkg/a' 'FuzzA ./pkg/a extra' 'Fuzz"A ./pkg/a'; do
  if out=$(printf '%s\n' "${bad}" | "${script}" matrix 2>&1); then
    fail "matrix: rejects [${bad}]" "${out}"
  elif [[ "${out}" == *"fuzz-ci: matrix"* ]]; then
    pass "matrix: rejects [${bad}] with a message"
  else
    fail "matrix: rejects [${bad}] with a message" "${out}"
  fi
done

real=$(cd "${root}" && make -s fuzz-targets | "${script}" matrix)
want_n=$(cd "${root}" && make -s fuzz-targets | wc -l | tr -d ' ')
got_n=$(grep -o '"target"' <<<"${real}" | wc -l | tr -d ' ')
expect_eq "matrix: one leg per line of make fuzz-targets" "${want_n}" "${got_n}"
if command -v jq >/dev/null; then
  if jq -e '.include | length > 0 and all(.[]; keys == ["target"])' <<<"${real}" >/dev/null; then
    pass "matrix: valid JSON with only a target key per leg"
  else
    fail "matrix: valid JSON with only a target key per leg" "${real}"
  fi
fi

# --- the workflow step that builds the matrix ----------------------------------
# Runs the step's own `run:` block, as the runner does (bash -eo pipefail), with a
# fake make and checks that a failure ends the step instead of writing `matrix=`.

wf="${root}/.github/workflows/fuzz.yaml"
step=$(awk '/- id: targets/{f=1} f&&/run: \|/{r=1;next} r&&/^      #|^      - /{exit} r{sub(/^          /,"");print}' "${wf}")
if [[ -z "${step}" ]]; then
  fail "workflow: found the matrix step" "${wf}"
else
  mkdir -p "${scratch}/fakeroot/scripts" "${scratch}/fakebin"
  cp "${script}" "${scratch}/fakeroot/scripts/fuzz-ci.sh"
  # run_step MAKE_BODY : exit code of the step; its $GITHUB_OUTPUT is ${scratch}/ghout
  run_step() {
    printf '#!/usr/bin/env bash\n%s\n' "$1" >"${scratch}/fakebin/make"
    chmod +x "${scratch}/fakebin/make"
    : >"${scratch}/ghout"
    (cd "${scratch}/fakeroot" && GITHUB_OUTPUT="${scratch}/ghout" PATH="${scratch}/fakebin:${PATH}" bash -eo pipefail -c "${step}" >/dev/null 2>&1)
  }
  if run_step "echo 'FuzzA ./pkg/a'" && [[ "$(cat "${scratch}/ghout")" == 'matrix={"include":[{"target":"FuzzA"}]}' ]]; then
    pass "workflow step: writes the matrix"
  else
    fail "workflow step: writes the matrix" "$(cat "${scratch}/ghout")"
  fi
  if run_step "exit 3"; then fail "workflow step: a failing make fails the step"; else pass "workflow step: a failing make fails the step"; fi
  if [[ ! -s "${scratch}/ghout" ]]; then pass "workflow step: a failing make writes no output"; else fail "workflow step: a failing make writes no output"; fi
  if run_step "true"; then fail "workflow step: an empty target list fails the step"; else pass "workflow step: an empty target list fails the step"; fi
  if run_step "echo 'garbage line here now'"; then fail "workflow step: an invalid target list fails the step"; else pass "workflow step: an invalid target list fails the step"; fi
fi

# --- crashers -------------------------------------------------------------

repo="${scratch}/repo"
mkdir -p "${repo}/pkg/p/testdata/fuzz/FuzzX" "${repo}/pkg/p/testdata/fuzz/FuzzY"
git -C "${repo}" init -q
printf 'go test fuzz v1\nstring("seed")\n' >"${repo}/pkg/p/testdata/fuzz/FuzzX/seed"
git -C "${repo}" add -A
git -C "${repo}" -c user.name=t -c user.email=t@example.com commit -q -m seed

run_crashers() { (cd "${repo}" && "${script}" crashers "$@"); }

out=$(run_crashers FuzzX "${scratch}/out1")
expect_eq "crashers: tracked seeds only gives no report" "" "${out}"
if [[ ! -e "${scratch}/out1" ]]; then pass "crashers: nothing copied without a crasher"; else fail "crashers: nothing copied without a crasher"; fi

printf 'go test fuzz v1\nstring("boom")\n' >"${repo}/pkg/p/testdata/fuzz/FuzzX/abc123"
printf 'go test fuzz v1\nstring("other")\n' >"${repo}/pkg/p/testdata/fuzz/FuzzY/def456"
out=$(run_crashers FuzzX "${scratch}/out2")
if [[ -f "${scratch}/out2/pkg/p/testdata/fuzz/FuzzX/abc123" && ! -e "${scratch}/out2/pkg/p/testdata/fuzz/FuzzX/seed" && ! -e "${scratch}/out2/pkg/p/testdata/fuzz/FuzzY" ]]; then
  pass "crashers: copies only the untracked inputs of the target, keeping the path"
else
  fail "crashers: copies only the untracked inputs of the target, keeping the path" "$(find "${scratch}/out2" -type f)"
fi
expect_has "crashers: report shows the input" "${out}" 'string("boom")'
expect_has "crashers: report has the reproduce command" "${out}" "go test -race ./pkg/p -run '^FuzzX\$'"
if [[ "${out}" != *'string("other")'* ]]; then pass "crashers: report leaves out other targets"; else fail "crashers: report leaves out other targets"; fi

# edge: a crasher over 4 KiB is cut in the report but copied whole
head -c 10000 /dev/zero | tr '\0' 'a' >"${repo}/pkg/p/testdata/fuzz/FuzzY/big"
out=$(run_crashers FuzzY "${scratch}/out3")
expect_has "crashers: a large input is truncated in the report" "${out}" "truncated"
expect_eq "crashers: a large input is copied whole" "10000" "$(wc -c <"${scratch}/out3/pkg/p/testdata/fuzz/FuzzY/big" | tr -d ' ')"

# sad path
for args in "" "NotFuzz ${scratch}/o" "FuzzX" "../Fuzz ${scratch}/o"; do
  # shellcheck disable=SC2086
  if out=$(run_crashers ${args} 2>&1); then
    fail "crashers: rejects [${args}]" "${out}"
  else
    pass "crashers: rejects [${args}]"
  fi
done
if out=$("${script}" bogus 2>&1); then fail "unknown command is rejected" "${out}"; else pass "unknown command is rejected"; fi

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
