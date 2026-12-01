#!/usr/bin/env bash
#
# Tests for scripts/check-merge-group.sh. Runs offline against fixture
# workflow trees, then checks the repo's real workflows (conformance).
#
# Usage: scripts/check-merge-group_test.sh

set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
script="${here}/check-merge-group.sh"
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

# wf DIR FILE TRIGGERS JOB_NAME : writes a minimal workflow with the given
# `on:` children (a literal block) and one job named JOB_NAME.
wf() {
  mkdir -p "$1"
  cat >"$1/$2" <<EOF
name: Fixture

on:
$3

jobs:
  result:
    name: $4
    runs-on: ubuntu-latest
    steps:
      - run: "true"
EOF
}

# expect DESC WANT_EXIT DIR [GREP] : runs the checker on DIR and asserts the
# exit code and, if given, that the output matches GREP.
expect() {
  local out code
  out=$("${script}" "$3" 2>&1)
  code=$?
  if [[ ${code} -ne $2 ]]; then
    fail "$1" "exit ${code}, want $2; output: ${out}"
  elif [[ -n "${4:-}" ]] && ! grep -Eq -- "$4" <<<"${out}"; then
    fail "$1" "output does not match /$4/: ${out}"
  else
    pass "$1"
  fi
}

pr='  pull_request:
    branches: [main]'
mg='  merge_group:
    types: [checks_requested]'

# Happy path.
wf "${work}/happy" a.yaml "${mg}
${pr}" "Unit Tests result"
expect "required-check workflow with merge_group passes" 0 "${work}/happy" "ok \(1 workflow"

# Sad paths.
wf "${work}/missing" a.yaml "${pr}" "Unit Tests result"
expect "required-check workflow without merge_group fails" 1 "${work}/missing" "a.yaml .*no .on: merge_group"

wf "${work}/one-of-two" good.yaml "${mg}" "A result"
wf "${work}/one-of-two" bad.yml "${pr}" "B result"
expect "a .yml file is checked too, and only the bad file is named" 1 "${work}/one-of-two" "bad.yml"
if "${script}" "${work}/one-of-two" 2>&1 | grep -q good.yaml; then
  fail "the passing file is not reported"
else
  pass "the passing file is not reported"
fi

# merge_group nested under another key, or in a comment, does not count.
wf "${work}/nested" a.yaml "  workflow_dispatch:
    inputs:
      merge_group:
        type: string" "X result"
expect "merge_group nested deeper than on: does not count" 1 "${work}/nested"
wf "${work}/commented" a.yaml "  # merge_group:
${pr}" "X result"
expect "commented-out merge_group does not count" 1 "${work}/commented"

expect "missing directory exits 2" 2 "${work}/does-not-exist" "not a directory"

# Edge cases.
mkdir -p "${work}/empty"
expect "empty directory passes" 0 "${work}/empty" "ok \(0 workflow"

wf "${work}/no-gate" a.yaml "${pr}" "build"
expect "workflow without a \"... result\" job is ignored" 0 "${work}/no-gate"

wf "${work}/quoted" a.yaml "${pr}" "'Unit Tests result'"
expect "quoted job name is still recognised" 1 "${work}/quoted"

wf "${work}/suffix" a.yaml "${pr}" "result checker"
expect "name that only contains \"result\" is ignored" 0 "${work}/suffix"

# Conformance: the repo's own workflows.
expect "repo workflows that gate main all run on merge_group" 0 "${here}/../.github/workflows"
for gate in "Unit Tests result" "Code Quality result" "Stress Tests result"; do
  if grep -rlq "name: ${gate}$" "${here}/../.github/workflows"; then
    pass "required check \"${gate}\" is produced by a workflow"
  else
    fail "required check \"${gate}\" is produced by a workflow"
  fi
done

echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
