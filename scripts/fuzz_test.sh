#!/usr/bin/env bash
#
# Tests for the `fuzz` and `fuzz-targets` Make targets. Runs offline and never
# starts a fuzzer: `make -n` prints the command, and the repo's Fuzz functions
# are checked against the target list (conformance).
#
# Usage: scripts/fuzz_test.sh

set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "${here}")"
cd "${root}" || exit 1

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

# "Target package" lines of `make fuzz-targets`
targets=$(make -s fuzz-targets 2>&1)

# --- fuzz-targets output ---------------------------------------------------

if [[ -n "${targets}" ]] && ! grep -Evq '^Fuzz[A-Za-z0-9_]* \./[a-z_/]+$' <<<"${targets}"; then
  pass "fuzz-targets prints only 'Target package' lines"
else
  fail "fuzz-targets prints only 'Target package' lines" "${targets}"
fi

dups=$(awk '{print $1}' <<<"${targets}" | sort | uniq -d)
if [[ -z "${dups}" ]]; then
  pass "no target is listed twice"
else
  fail "no target is listed twice" "${dups}"
fi

# --- conformance: every Fuzz function is a listed target, and the reverse -----

# fuzz_funcs ROOT : "Func ./dir" lines for the Fuzz functions in ROOT/pkg and ROOT/internal
fuzz_funcs() {
  (cd "$1" && grep -rE --include='*_test.go' '^func Fuzz[A-Za-z0-9_]*\(' pkg internal 2>/dev/null |
    sed -E 's#^(.*)/[^/]*_test\.go:func (Fuzz[A-Za-z0-9_]*)\(.*#\2 ./\1#' | sort)
}

# matches ROOT LISTED : succeeds when the Fuzz functions of ROOT are exactly LISTED
matches() {
  local found
  found=$(fuzz_funcs "$1")
  [[ -n "${found}" && "${found}" == "$(sort <<<"$2")" ]]
}

if matches "${root}" "${targets}"; then
  pass "the Fuzz functions in the repo are exactly the targets in the Makefile"
else
  fail "the Fuzz functions in the repo are exactly the targets in the Makefile" \
    "$(diff <(fuzz_funcs "${root}") <(sort <<<"${targets}") | tr '\n' ';')"
fi

# the check itself: a fixture tree with two Fuzz functions
fixture=$(mktemp -d)
trap 'rm -rf "${fixture}"' EXIT
mkdir -p "${fixture}/pkg/a" "${fixture}/pkg/b"
printf 'package a\n\nfunc FuzzOne(f *testing.F) {}\n' >"${fixture}/pkg/a/one_test.go"
printf 'package b\n\nfunc FuzzTwo(f *testing.F) {}\n' >"${fixture}/pkg/b/two_test.go"
if matches "${fixture}" $'FuzzOne ./pkg/a\nFuzzTwo ./pkg/b'; then
  pass "the check passes when the list matches the Fuzz functions"
else
  fail "the check passes when the list matches the Fuzz functions"
fi
if ! matches "${fixture}" "FuzzOne ./pkg/a"; then
  pass "the check fails when a Fuzz function is missing from the list"
else
  fail "the check fails when a Fuzz function is missing from the list"
fi
if ! matches "${fixture}" $'FuzzOne ./pkg/a\nFuzzTwo ./pkg/b\nFuzzGone ./pkg/c'; then
  pass "the check fails when the list names a Fuzz function that does not exist"
else
  fail "the check fails when the list names a Fuzz function that does not exist"
fi
if ! matches "${fixture}" $'FuzzOne ./pkg/a\nFuzzTwo ./pkg/a'; then
  pass "the check fails when a target maps to the wrong package"
else
  fail "the check fails when a target maps to the wrong package"
fi

# every target the fuzzer can find a crash in has somewhere to keep it
while read -r name pkg; do
  [[ -z "${name}" ]] && continue
  if [[ -n "$(find "${pkg}/testdata/fuzz/${name}" -type f 2>/dev/null | head -1)" ]]; then
    pass "${name} has a committed seed corpus"
  else
    fail "${name} has a committed seed corpus" "${pkg}/testdata/fuzz/${name} is empty or missing"
  fi
done <<<"${targets}"

# every corpus file is a fuzz corpus file, and the corpus is small
bad=$(find pkg internal -path '*/testdata/fuzz/*' -type f -exec sh -c 'head -1 "$1" | grep -qx "go test fuzz v1" || echo "$1"' _ {} \;)
if [[ -z "${bad}" ]]; then
  pass "every corpus file starts with the go test fuzz v1 header"
else
  fail "every corpus file starts with the go test fuzz v1 header" "${bad}"
fi
size=$(find pkg internal -path '*/testdata/fuzz/*' -type f -exec cat {} + | wc -c)
if [[ ${size} -lt 100000 ]]; then
  pass "the committed corpus is small (${size} bytes)"
else
  fail "the committed corpus is small" "${size} bytes: generate large inputs in the harness"
fi

# --- make fuzz ---------------------------------------------------------------

# expect_fail DESC FUZZ_ARG : make fuzz must exit non-zero, name the target list
# and run no go command.
expect_fail() {
  local out code
  out=$(make fuzz "FUZZ=$2" 2>&1)
  code=$?
  if [[ ${code} -ne 0 ]] && grep -q 'is not a fuzz target' <<<"${out}" && grep -q 'FuzzAddBundle' <<<"${out}" &&
    ! grep -q 'go test' <<<"${out}"; then
    pass "$1"
  else
    fail "$1" "exit ${code}: ${out}"
  fi
}
expect_fail "an unknown target is rejected with the list of targets" "FuzzNope"
expect_fail "a missing target is rejected" ""
expect_fail "a prefix of a target is rejected" "FuzzAddBun"
expect_fail "a regexp is not a target" ".*"

# expect_cmd DESC MAKE_ARGS WANT : the dry run prints a go test command that matches WANT
expect_cmd() {
  local out
  # shellcheck disable=SC2086 # MAKE_ARGS is a list of VAR=value words
  out=$(make -n fuzz $2 2>&1)
  if grep -Fq -- "$3" <<<"${out}"; then
    pass "$1"
  else
    fail "$1" "want ${3}: ${out}"
  fi
}
expect_cmd "a target runs only itself in its own package" "FUZZ=FuzzAddBundle" "go test './pkg/buffer' -race -run '^\$' -fuzz '^FuzzAddBundle\$' -fuzztime='30s'"
expect_cmd "a target of the client package maps to it" "FUZZ=FuzzAddEvents" "go test './pkg/client' -race -run '^\$' -fuzz '^FuzzAddEvents\$'"
expect_cmd "FuzzAddEventsResponse is selected by its own anchored name" "FUZZ=FuzzAddEventsResponse" "-fuzz '^FuzzAddEventsResponse\$'"
expect_cmd "FUZZ_PARALLEL defaults to 4 workers" "FUZZ=FuzzAddBundle" "-parallel='4'"
expect_cmd "FUZZ_PARALLEL reaches go test" "FUZZ=FuzzAddBundle FUZZ_PARALLEL=2" "-parallel='2'"
expect_cmd "FUZZTIME reaches go test" "FUZZ=FuzzAddBundle FUZZTIME=7s" "-fuzztime='7s'"

# make help lists the targets (a `##` description)
help=$(make -s help)
if grep -q '^  fuzz ' <<<"${help}" && grep -q '^  fuzz-targets ' <<<"${help}"; then
  pass "make help lists fuzz and fuzz-targets"
else
  fail "make help lists fuzz and fuzz-targets" "${help}"
fi

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
