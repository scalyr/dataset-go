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
# Tests for scripts/bench-compare.sh. Runs offline: the script runs in a
# throwaway git repo, with a fake `go` first on PATH. The fake answers
# `go test` with canned benchmark lines (or fails, or hangs) and resolves
# `go tool -n benchstat` to a fake benchstat that prints its arguments.
#
# Usage: scripts/bench-compare_test.sh

set -uo pipefail

scripts_dir="$(cd "$(dirname "$0")" && pwd)"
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

# Fake `go`. Every `go test` call is appended to ${CALLS} as "<side> <args>",
# where side is "base" inside the base worktree and "head" otherwise.
#   STUB_FAIL=base|head  that side's `go test` fails
#   STUB_NO_BENCH_BASE=1 the base side prints no benchmark lines
#   STUB_HANG=base       the base side writes its pid to ${work}/hang.pid and sleeps
mkdir -p "${work}/bin"
cat >"${work}/bin/go" <<'FAKE'
#!/usr/bin/env bash
if [[ "$1" == -C && "$3" == tool && "$4" == -n && "$5" == benchstat ]]; then
  echo "${FAKE_BIN}/benchstat"
  exit 0
fi
[[ "$1" == test ]] || { echo "fake go: unexpected: $*" >&2; exit 2; }
side=head
[[ "${PWD}" == */base ]] && side=base
echo "${side} $*" >>"${CALLS}"
[[ "${STUB_FAIL:-}" == "${side}" ]] && { echo "fake go: benchmark failed" >&2; exit 1; }
if [[ "${STUB_HANG:-}" == "${side}" ]]; then
  echo $$ >"${HANG_PID}"
  exec sleep 30
fi
echo "goos: fake"
if [[ "${side}" == head || -z "${STUB_NO_BENCH_BASE:-}" ]]; then
  echo "BenchmarkFake-8   100   ${side}0 ns/op"
fi
echo "ok   fake 0.1s"
FAKE
cat >"${work}/bin/benchstat" <<'FAKE'
#!/usr/bin/env bash
echo "fake benchstat $*"
for a in "$@"; do cat "${a#*=}"; done
FAKE
chmod +x "${work}/bin/go" "${work}/bin/benchstat"

# new_repo NAME : a git repo with the scripts under test, on branch main.
new_repo() {
  local dir="${work}/$1"
  mkdir -p "${dir}/scripts" "${dir}/tools"
  cp "${scripts_dir}/bench-compare.sh" "${scripts_dir}/go-tool.sh" "${dir}/scripts/"
  echo "module fake" >"${dir}/go.mod"
  touch "${dir}/tools/go.mod"
  (
    cd "${dir}" || exit 1
    git init --quiet --initial-branch=main
    git -c user.name=t -c user.email=t@example.com add -A
    git -c user.name=t -c user.email=t@example.com commit --quiet -m init
  )
  echo "${dir}"
}

# run REPO ARGS... : runs the script from REPO with a private TMPDIR.
run() {
  local repo="$1"
  shift
  rm -rf "${work}/tmp" "${work}/calls"
  mkdir -p "${work}/tmp"
  out=$(cd "${repo}" && PATH="${work}/bin:${PATH}" TMPDIR="${work}/tmp" \
    FAKE_BIN="${work}/bin" CALLS="${work}/calls" HANG_PID="${work}/hang.pid" \
    ./scripts/bench-compare.sh "$@" 2>&1)
  rc=$?
}

# clean REPO : no extra worktree, no change in the tree, nothing left in TMPDIR.
clean() {
  [[ "$(git -C "$1" worktree list | wc -l)" -eq 1 ]] &&
    [[ -z "$(git -C "$1" status --porcelain)" ]] &&
    [[ -z "$(ls -A "${work}/tmp")" ]]
}

repo=$(new_repo repo)

# --- happy path: both sides run, benchstat compares them, nothing is left ---
run "${repo}" main
if [[ ${rc} -eq 0 ]] && grep -q "fake benchstat base=base.txt head=head.txt" <<<"${out}" &&
  grep -q "base0 ns/op" <<<"${out}" && grep -q "head0 ns/op" <<<"${out}"; then
  pass "compares base with the working tree"
else
  fail "compares base with the working tree" "rc=${rc} out=${out}"
fi
if clean "${repo}"; then pass "leaves no worktree or files after success"; else
  fail "leaves no worktree or files after success" "$(git -C "${repo}" worktree list; ls -A "${work}/tmp")"
fi

# --- edge: BASE defaults to main ---
run "${repo}"
if [[ ${rc} -eq 0 ]] && grep -q "Running benchmarks on main" <<<"${out}"; then
  pass "BASE defaults to main"
else
  fail "BASE defaults to main" "rc=${rc} out=${out}"
fi

# --- seam: go test gets the documented flags, base first ---
BENCH='Foo|Bar' BENCH_COUNT=3 BENCH_TIME=10x run "${repo}" main
want="base test -run ^\$ -bench Foo|Bar -benchmem -count=3 -benchtime=10x ./...
head test -run ^\$ -bench Foo|Bar -benchmem -count=3 -benchtime=10x ./..."
if [[ ${rc} -eq 0 && "$(cat "${work}/calls")" == "${want}" ]]; then
  pass "passes BENCH, BENCH_COUNT and BENCH_TIME to go test"
else
  fail "passes BENCH, BENCH_COUNT and BENCH_TIME to go test" "calls=$(cat "${work}/calls" 2>/dev/null)"
fi
run "${repo}" main
if grep -q -- "-count=6 ./...$" "${work}/calls" && ! grep -q -- "-benchtime" "${work}/calls"; then
  pass "defaults to -count=6 and go test's -benchtime"
else
  fail "defaults to -count=6 and go test's -benchtime" "calls=$(cat "${work}/calls")"
fi

# --- edge: a base without benchmarks shows the working tree only ---
STUB_NO_BENCH_BASE=1 run "${repo}" main
if [[ ${rc} -eq 0 ]] && grep -q "main has no benchmarks" <<<"${out}" &&
  grep -q "fake benchstat head=head.txt$" <<<"${out}" && clean "${repo}"; then
  pass "a base without benchmarks shows the working tree only"
else
  fail "a base without benchmarks shows the working tree only" "rc=${rc} out=${out}"
fi

# --- BENCH_OUT keeps the results ---
BENCH_OUT="${work}/results" run "${repo}" main
if [[ ${rc} -eq 0 && -s "${work}/results/base.txt" && -s "${work}/results/head.txt" &&
  -s "${work}/results/benchstat.txt" ]]; then
  pass "BENCH_OUT receives base.txt, head.txt and benchstat.txt"
else
  fail "BENCH_OUT receives base.txt, head.txt and benchstat.txt" "$(ls "${work}/results" 2>&1)"
fi
if clean "${repo}"; then pass "BENCH_OUT outside the repo leaves the tree clean"; else
  fail "BENCH_OUT outside the repo leaves the tree clean"
fi

# --- sad path: unknown BASE ---
run "${repo}" no-such-ref
if [[ ${rc} -eq 2 ]] && grep -q "unknown BASE: no-such-ref" <<<"${out}" && clean "${repo}" &&
  [[ ! -e "${work}/calls" ]]; then
  pass "an unknown BASE fails before running anything"
else
  fail "an unknown BASE fails before running anything" "rc=${rc} out=${out}"
fi

# --- sad path: invalid BENCH_COUNT ---
for c in 0 abc -1; do
  BENCH_COUNT="${c}" run "${repo}" main
  if [[ ${rc} -eq 2 ]] && grep -q "BENCH_COUNT must be a positive integer" <<<"${out}"; then
    pass "BENCH_COUNT=${c} is rejected"
  else
    fail "BENCH_COUNT=${c} is rejected" "rc=${rc} out=${out}"
  fi
done

# --- sad path: a failing benchmark fails the script and still cleans up ---
for side in base head; do
  STUB_FAIL="${side}" run "${repo}" main
  if [[ ${rc} -ne 0 ]] && ! grep -q "fake benchstat" <<<"${out}" && clean "${repo}"; then
    pass "a failure on the ${side} side fails and cleans up"
  else
    fail "a failure on the ${side} side fails and cleans up" "rc=${rc} out=${out}"
  fi
done

# --- edge: the working tree's uncommitted changes are benchmarked, and kept ---
echo "local change" >"${repo}/local.txt"
run "${repo}" main
if [[ ${rc} -eq 0 && "$(cat "${repo}/local.txt")" == "local change" ]] &&
  [[ "$(git -C "${repo}" status --porcelain)" == "?? local.txt" ]]; then
  pass "uncommitted files in the working tree are left alone"
else
  fail "uncommitted files in the working tree are left alone" "status=$(git -C "${repo}" status --porcelain)"
fi
rm -f "${repo}/local.txt"

# --- interrupted run (Ctrl-C kills the whole process group) still cleans up ---
rm -rf "${work}/tmp" "${work}/hang.pid"
mkdir -p "${work}/tmp"
(cd "${repo}" && PATH="${work}/bin:${PATH}" TMPDIR="${work}/tmp" FAKE_BIN="${work}/bin" \
  CALLS="${work}/calls" HANG_PID="${work}/hang.pid" STUB_HANG=base \
  exec ./scripts/bench-compare.sh main >/dev/null 2>&1) &
script_pid=$!
for _ in $(seq 1 100); do
  [[ -s "${work}/hang.pid" ]] && break
  sleep 0.1
done
kill -TERM "${script_pid}" "$(cat "${work}/hang.pid")" 2>/dev/null
wait "${script_pid}" 2>/dev/null
rc=$?
if [[ ${rc} -ne 0 ]] && clean "${repo}"; then
  pass "an interrupted run removes the worktree"
else
  fail "an interrupted run removes the worktree" "rc=${rc} $(git -C "${repo}" worktree list)"
fi

echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
